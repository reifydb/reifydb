// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod checks;
pub(crate) mod ringbuffer;
pub(crate) mod series;
pub(crate) mod table;

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::retry::RetryStrategy;
use reifydb_runtime::context::clock::Instant;
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

use super::{BulkInsertResult, coerce::RowCoercer};
use crate::{
	bulk_insert::{
		builder::{
			ringbuffer::execute_ringbuffer_insert, series::execute_series_insert,
			table::execute_table_insert,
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

pub struct BulkInsertBuilder<'e> {
	engine: &'e StandardEngine,
	identity: IdentityId,
	pending_tables: Vec<PendingTableInsert>,
	pending_ringbuffers: Vec<PendingRingBufferInsert>,
	pending_series: Vec<PendingSeriesInsert>,
	pending_markers: Vec<Arc<[Instant]>>,
}

impl<'e> BulkInsertBuilder<'e> {
	pub(crate) fn new(engine: &'e StandardEngine, identity: IdentityId) -> Self {
		Self {
			engine,
			identity,
			pending_tables: Vec::new(),
			pending_ringbuffers: Vec::new(),
			pending_series: Vec::new(),
			pending_markers: Vec::new(),
		}
	}

	pub fn table<'a>(&'a mut self, qualified_name: &str) -> TableInsertBuilder<'a, 'e> {
		let (namespace, table) = parse_qualified_name(qualified_name);
		TableInsertBuilder::new(self, namespace, table)
	}

	pub fn ringbuffer<'a>(&'a mut self, qualified_name: &str) -> RingBufferInsertBuilder<'a, 'e> {
		let (namespace, ringbuffer) = parse_qualified_name(qualified_name);
		RingBufferInsertBuilder::new(self, namespace, ringbuffer)
	}

	pub fn series<'a>(&'a mut self, qualified_name: &str) -> SeriesInsertBuilder<'a, 'e> {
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
		let attempt = Attempt {
			builder: self,
			catalog: &catalog,
			services: &services,
		};
		commit_attempt(&attempt, &mut transaction)
	}

	#[inline]
	fn total_pending_rows(&self) -> usize {
		self.pending_tables.iter().map(|p| p.row_count()).sum::<usize>()
			+ self.pending_ringbuffers.iter().map(|p| p.row_count()).sum::<usize>()
			+ self.pending_series.iter().map(|p| p.row_count()).sum::<usize>()
	}
}

fn run_with_retry(builder: &BulkInsertBuilder<'_>) -> Result<BulkInsertResult, ValueError> {
	RetryStrategy::default().retry(builder.engine.rng(), "bulk_insert", || builder.run())
}

struct Attempt<'a, 'e> {
	builder: &'a BulkInsertBuilder<'e>,
	catalog: &'a Catalog,
	services: &'a Arc<Services>,
}

fn commit_attempt(
	attempt: &Attempt<'_, '_>,
	transaction: &mut CommandTransaction,
) -> Result<BulkInsertResult, ValueError> {
	let total_rows = attempt.builder.total_pending_rows();
	run_checked(transaction, total_rows, |transaction| attempt.write(transaction))
}

impl Attempt<'_, '_> {
	fn write(&self, transaction: &mut CommandTransaction) -> Result<BulkInsertResult, ValueError> {
		self.attach_markers(transaction)?;
		let writer = self.build_writer(transaction);
		let mut command = Transaction::Command(transaction);
		load_flow_diff_need(writer.catalog, &mut command)?;
		let result = run_all_pending(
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
fn run_all_pending(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	pending_tables: &[PendingTableInsert],
	pending_ringbuffers: &[PendingRingBufferInsert],
	pending_series: &[PendingSeriesInsert],
) -> Result<BulkInsertResult, ValueError> {
	let mut result = BulkInsertResult::default();
	for pending in pending_tables {
		result.tables.push(execute_table_insert(writer, txn, pending)?);
	}
	for pending in pending_ringbuffers {
		result.ringbuffers.push(execute_ringbuffer_insert(writer, txn, pending)?);
	}
	for pending in pending_series {
		result.series.push(execute_series_insert(writer, txn, pending)?);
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
