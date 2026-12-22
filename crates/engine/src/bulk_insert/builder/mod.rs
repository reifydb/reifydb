// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod checks;
pub(crate) mod ringbuffer;
pub(crate) mod series;
pub(crate) mod table;

use std::{marker::PhantomData, sync::Arc};

use reifydb_catalog::catalog::Catalog;
use reifydb_core::retry::RetryStrategy;
use reifydb_runtime::context::clock::Instant;
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

use super::{BulkInsertResult, coerce::RowCoercer};
use crate::{
	bulk_insert::{
		builder::{
			ringbuffer::execute_ringbuffer_insert,
			series::execute_series_insert,
			table::{execute_table_insert, has_keyed_table},
		},
		storage::{
			ringbuffer::{PendingRingBufferInsert, RingBufferInsertBuilder},
			series::{PendingSeriesInsert, SeriesInsertBuilder},
			table::{PendingTableInsert, TableInsertBuilder},
		},
	},
	engine::StandardEngine,
	flow_sync::{load_flow_diff_need, sync_transactional_views},
	vm::services::Services,
};

pub trait ValidationMode: internal::Internal + 'static {
	const VALIDATED: bool;

	fn run<F, R>(txn: &mut CommandTransaction, total_rows: usize, body: F) -> Result<R, ValueError>
	where
		F: FnOnce(&mut CommandTransaction) -> Result<R, ValueError>;
}

pub struct Validated;
impl ValidationMode for Validated {
	const VALIDATED: bool = true;

	fn run<F, R>(txn: &mut CommandTransaction, total_rows: usize, body: F) -> Result<R, ValueError>
	where
		F: FnOnce(&mut CommandTransaction) -> Result<R, ValueError>,
	{
		run_checked(txn, total_rows, body)
	}
}

pub struct Unchecked;
impl ValidationMode for Unchecked {
	const VALIDATED: bool = false;

	fn run<F, R>(txn: &mut CommandTransaction, _total_rows: usize, body: F) -> Result<R, ValueError>
	where
		F: FnOnce(&mut CommandTransaction) -> Result<R, ValueError>,
	{
		txn.execute_bulk_unchecked(body)
	}
}

fn run_checked<F, R>(txn: &mut CommandTransaction, total_rows: usize, body: F) -> Result<R, ValueError>
where
	F: FnOnce(&mut CommandTransaction) -> Result<R, ValueError>,
{
	if total_rows > 0 {
		txn.reserve_writes(total_rows.saturating_mul(2))?;
	}
	let r = body(txn)?;
	txn.commit()?;
	Ok(r)
}

pub mod internal {

	use super::{Unchecked, Validated};
	pub trait Internal {}
	impl Internal for Validated {}
	impl Internal for Unchecked {}
}

pub struct BulkInsertBuilder<'e, V: ValidationMode = Validated> {
	engine: &'e StandardEngine,
	identity: IdentityId,
	pending_tables: Vec<PendingTableInsert>,
	pending_ringbuffers: Vec<PendingRingBufferInsert>,
	pending_series: Vec<PendingSeriesInsert>,
	pending_markers: Vec<Arc<[Instant]>>,
	_validation: PhantomData<V>,
}

impl<'e> BulkInsertBuilder<'e, Validated> {
	pub(crate) fn new(engine: &'e StandardEngine, identity: IdentityId) -> Self {
		Self {
			engine,
			identity,
			pending_tables: Vec::new(),
			pending_ringbuffers: Vec::new(),
			pending_series: Vec::new(),
			pending_markers: Vec::new(),
			_validation: PhantomData,
		}
	}
}

impl<'e> BulkInsertBuilder<'e, Unchecked> {
	pub(crate) fn new_unchecked(engine: &'e StandardEngine, identity: IdentityId) -> Self {
		Self {
			engine,
			identity,
			pending_tables: Vec::new(),
			pending_ringbuffers: Vec::new(),
			pending_series: Vec::new(),
			pending_markers: Vec::new(),
			_validation: PhantomData,
		}
	}
}

impl<'e, V: ValidationMode> BulkInsertBuilder<'e, V> {
	pub fn table<'a>(&'a mut self, qualified_name: &str) -> TableInsertBuilder<'a, 'e, V> {
		let (namespace, table) = parse_qualified_name(qualified_name);
		TableInsertBuilder::new(self, namespace, table)
	}

	pub fn ringbuffer<'a>(&'a mut self, qualified_name: &str) -> RingBufferInsertBuilder<'a, 'e, V> {
		let (namespace, ringbuffer) = parse_qualified_name(qualified_name);
		RingBufferInsertBuilder::new(self, namespace, ringbuffer)
	}

	pub fn series<'a>(&'a mut self, qualified_name: &str) -> SeriesInsertBuilder<'a, 'e, V> {
		let (namespace, series) = parse_qualified_name(qualified_name);
		SeriesInsertBuilder::new(self, namespace, series)
	}

	pub fn marker(&mut self, t0s: Arc<[Instant]>) -> &mut Self {
		self.pending_markers.push(t0s);
		self
	}

	pub(crate) fn add_table_insert(&mut self, pending: PendingTableInsert) {
		if pending.encoded.is_empty()
			&& let Some(same) = self.pending_tables.iter_mut().find(|other| {
				other.encoded.is_empty()
					&& other.table == pending.table && other.namespace == pending.namespace
			}) {
			same.rows.extend(pending.rows);
			return;
		}
		self.pending_tables.push(pending);
	}

	pub(crate) fn add_ringbuffer_insert(&mut self, pending: PendingRingBufferInsert) {
		self.pending_ringbuffers.push(pending);
	}

	pub(crate) fn add_series_insert(&mut self, pending: PendingSeriesInsert) {
		self.pending_series.push(pending);
	}

	pub fn execute(self) -> Result<BulkInsertResult, ValueError> {
		run_with_retry(&self)
	}

	fn run(&self) -> Result<BulkInsertResult, ValueError> {
		self.engine.reject_if_read_only()?;
		let mut transaction = self.engine.begin_command(self.identity)?;
		let catalog = self.engine.catalog();
		let services = self.engine.services();
		let checked_commit = self.is_commit_checked(&catalog, &mut transaction)?;
		let attempt = Attempt {
			builder: self,
			catalog: &catalog,
			services: &services,
		};
		match checked_commit {
			true => commit_attempt::<Validated, V>(&attempt, &mut transaction),
			false => commit_attempt::<V, V>(&attempt, &mut transaction),
		}
	}

	fn is_commit_checked(
		&self,
		catalog: &Catalog,
		transaction: &mut CommandTransaction,
	) -> Result<bool, ValueError> {
		Ok(!self.pending_ringbuffers.is_empty() || has_keyed_table(catalog, transaction, &self.pending_tables)?)
	}

	#[inline]
	fn total_pending_rows(&self) -> usize {
		self.pending_tables.iter().map(|p| p.row_count()).sum::<usize>()
			+ self.pending_ringbuffers.iter().map(|p| p.row_count()).sum::<usize>()
			+ self.pending_series.iter().map(|p| p.row_count()).sum::<usize>()
	}
}

fn run_with_retry<V>(builder: &BulkInsertBuilder<'_, V>) -> Result<BulkInsertResult, ValueError>
where
	V: ValidationMode,
{
	RetryStrategy::default().retry(builder.engine.rng(), "bulk_insert", || builder.run())
}

struct Attempt<'a, 'e, V>
where
	V: ValidationMode,
{
	builder: &'a BulkInsertBuilder<'e, V>,
	catalog: &'a Catalog,
	services: &'a Arc<Services>,
}

fn commit_attempt<C, V>(
	attempt: &Attempt<'_, '_, V>,
	transaction: &mut CommandTransaction,
) -> Result<BulkInsertResult, ValueError>
where
	C: ValidationMode,
	V: ValidationMode,
{
	let total_rows = attempt.builder.total_pending_rows();
	C::run(transaction, total_rows, |transaction| attempt.write(transaction))
}

impl<V> Attempt<'_, '_, V>
where
	V: ValidationMode,
{
	fn write(&self, transaction: &mut CommandTransaction) -> Result<BulkInsertResult, ValueError> {
		self.attach_markers(transaction)?;
		let writer = self.build_writer(transaction);
		let mut command = Transaction::Command(transaction);
		load_flow_diff_need(writer.catalog, &mut command)?;
		let result = run_all_pending::<V>(
			&writer,
			transaction,
			&self.builder.pending_tables,
			&self.builder.pending_ringbuffers,
			&self.builder.pending_series,
		)?;
		let command = Transaction::Command(transaction);
		sync_transactional_views(writer.services, command)?;
		Ok(result)
	}

	fn attach_markers(&self, transaction: &mut CommandTransaction) -> Result<(), ValueError> {
		for t0s in &self.builder.pending_markers {
			transaction.attach_marker(t0s.clone())?;
		}
		Ok(())
	}

	fn build_writer(&self, transaction: &CommandTransaction) -> Writer<'_> {
		Writer {
			catalog: self.catalog,
			services: self.services,
			now: self.builder.engine.clock().now(),
			coercer: RowCoercer::new(transaction.context().clone()),
		}
	}
}

pub(crate) struct Writer<'a> {
	catalog: &'a Catalog,
	services: &'a Arc<Services>,
	now: DateTime,
	coercer: RowCoercer,
}

#[inline]
fn run_all_pending<V: ValidationMode>(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	pending_tables: &[PendingTableInsert],
	pending_ringbuffers: &[PendingRingBufferInsert],
	pending_series: &[PendingSeriesInsert],
) -> Result<BulkInsertResult, ValueError> {
	let mut result = BulkInsertResult::default();
	for pending in pending_tables {
		result.tables.push(execute_table_insert::<V>(writer, txn, pending)?);
	}
	for pending in pending_ringbuffers {
		result.ringbuffers.push(execute_ringbuffer_insert::<V>(writer, txn, pending)?);
	}
	for pending in pending_series {
		result.series.push(execute_series_insert::<V>(writer, txn, pending)?);
	}
	Ok(result)
}

fn parse_qualified_name(qualified_name: &str) -> (String, String) {
	if let Some((ns, name)) = qualified_name.rsplit_once("::") {
		(ns.to_string(), name.to_string())
	} else {
		("default".to_string(), qualified_name.to_string())
	}
}

#[cfg(test)]
mod tests;
