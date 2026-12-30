// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod checks;
pub(crate) mod ringbuffer;
pub(crate) mod series;
pub(crate) mod table;

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::retry::RetryStrategy;
use reifydb_engine_api::{
	bulk_insert::{BulkInsertResult, builder::BulkInsertBatch},
	engine::StandardEngine,
};
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, identity::IdentityId},
};

use super::coerce::RowCoercer;
use crate::{
	bulk_insert::builder::{
		ringbuffer::execute_ringbuffer_insert, series::execute_series_insert, table::execute_table_insert,
	},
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

pub(crate) struct BulkInsert<'a> {
	pub(crate) engine: &'a StandardEngine,
	pub(crate) services: &'a Arc<Services>,
	pub(crate) identity: IdentityId,
	pub(crate) batch: &'a BulkInsertBatch,
}

impl BulkInsert<'_> {
	pub(crate) fn execute(&self) -> Result<BulkInsertResult, ValueError> {
		RetryStrategy::default().retry(self.engine.rng(), "bulk_insert", || self.run())
	}

	fn run(&self) -> Result<BulkInsertResult, ValueError> {
		self.engine.reject_if_read_only()?;
		let mut transaction = self.engine.begin_command(self.identity)?;
		let catalog = self.engine.catalog();
		let attempt = Attempt {
			insert: self,
			catalog: &catalog,
		};
		commit_attempt(&attempt, &mut transaction)
	}
}

struct Attempt<'a> {
	insert: &'a BulkInsert<'a>,
	catalog: &'a Catalog,
}

fn commit_attempt(attempt: &Attempt<'_>, transaction: &mut CommandTransaction) -> Result<BulkInsertResult, ValueError> {
	let total_rows = attempt.insert.batch.total_rows();
	run_checked(transaction, total_rows, |transaction| attempt.write(transaction))
}

impl Attempt<'_> {
	fn write(&self, transaction: &mut CommandTransaction) -> Result<BulkInsertResult, ValueError> {
		self.attach_markers(transaction)?;
		let writer = self.build_writer(transaction);
		let mut command = Transaction::Command(transaction);
		load_flow_diff_need(writer.catalog, &mut command)?;
		let result = run_all_pending(&writer, transaction, self.insert.batch)?;
		let command = Transaction::Command(transaction);
		sync_transactional_views(writer.services, command)?;
		Ok(result)
	}

	fn attach_markers(&self, transaction: &mut CommandTransaction) -> Result<(), ValueError> {
		for t0s in &self.insert.batch.markers {
			transaction.attach_marker(t0s.clone())?;
		}
		Ok(())
	}

	fn build_writer(&self, transaction: &CommandTransaction) -> Writer<'_> {
		Writer {
			catalog: self.catalog,
			services: self.insert.services,
			now: self.insert.engine.clock().now(),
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
	batch: &BulkInsertBatch,
) -> Result<BulkInsertResult, ValueError> {
	let mut result = BulkInsertResult::default();
	for pending in &batch.tables {
		result.tables.push(execute_table_insert(writer, txn, pending)?);
	}
	for pending in &batch.ringbuffers {
		result.ringbuffers.push(execute_ringbuffer_insert(writer, txn, pending)?);
	}
	for pending in &batch.series {
		result.series.push(execute_series_insert(writer, txn, pending)?);
	}
	Ok(result)
}
