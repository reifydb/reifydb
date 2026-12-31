// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, num::NonZeroU64, ops::Range, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
use reifydb_engine_api::{
	backfill::{BackfillScan, ScanOrder},
	bulk_insert::{BulkInsertResult, builder::BulkInsertBatch},
	engine::{
		StandardEngine,
		run::RunTransaction,
		runtime::{ConsumeChange, EngineRuntime, EphemeralSubscribeDone},
	},
};
#[cfg(not(feature = "column"))]
use reifydb_model::internal_err;
use reifydb_model::{
	execution::ExecutionResult,
	interface::{
		catalog::{
			column_block::ColumnBlock,
			ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
			object::ObjectId,
			policy::SessionOp,
			ringbuffer::RingBuffer,
			series::Series,
			storage::StorageId,
		},
		resolved::buffer::ResolvedSeries,
	},
	key::any::TaggedKey,
	ring::Ring,
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_runtime::context::stop::StopSignal;
use reifydb_transaction_api::transaction::{
	RqlExecutor, Transaction, admin::AdminTransaction, query::QueryTransaction,
};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		identity::IdentityId,
		partition::{Partition, ScanPartitions},
		row_number::RowNumber,
	},
};

#[cfg(feature = "column")]
use crate::vm::volcano::scan::column_sealed::sealed_series_block;
use crate::{
	backfill::{BackfillCursor, run_partitioned},
	bulk_insert::builder::BulkInsert,
	engine::run::QueryRun,
	partition::forget_empty_partitions,
	transaction::operation::ringbuffer::{release_ring_rows, save_ring},
	vm::{
		executor::Executor,
		volcano::{
			query::{Next, QueryContext, QueryNode, query_budget},
			scan::series::SeriesScanNode,
		},
	},
};

pub(crate) struct EngineRuntimeImpl {
	pub(crate) executor: Executor,
	rql: Arc<dyn RqlExecutor>,
}

impl EngineRuntimeImpl {
	pub(crate) fn new(executor: Executor) -> Self {
		Self {
			rql: Arc::new(executor.clone()),
			executor,
		}
	}
}

impl EngineRuntime for EngineRuntimeImpl {
	fn rql_executor(&self) -> Arc<dyn RqlExecutor> {
		Arc::clone(&self.rql)
	}

	fn run(&self, transaction: RunTransaction, rql: &str, params: Params, stop: StopSignal) -> ExecutionResult {
		QueryRun::new(self.executor.clone(), transaction, rql, params).with_stop(stop).run_to_end()
	}

	fn check_session(&self, tx: &mut Transaction<'_>, operation: SessionOp) -> Result<(), ValueError> {
		self.executor.check_session(tx, operation)
	}

	fn ephemeral_subscribe(
		&self,
		txn: &mut QueryTransaction,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> Result<EphemeralSubscribeOutcome, ValueError> {
		self.executor.ephemeral_subscribe(txn, query, params, options)
	}

	fn ephemeral_subscribe_then(
		&self,
		txn: QueryTransaction,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
		done: EphemeralSubscribeDone,
	) {
		self.executor.ephemeral_subscribe_then(txn, query, params, options, done)
	}

	fn durable_subscription_authorize_connect(
		&self,
		txn: &mut QueryTransaction,
		namespace: &str,
		name: &str,
	) -> Result<(), ValueError> {
		self.executor.durable_subscription_authorize_connect(txn, namespace, name)
	}

	fn bulk_insert(
		&self,
		engine: &StandardEngine,
		identity: IdentityId,
		batch: &BulkInsertBatch,
	) -> Result<BulkInsertResult, ValueError> {
		BulkInsert {
			engine,
			services: self.executor.services(),
			identity,
			batch,
		}
		.execute()
	}

	fn shutdown(&self) {
		#[cfg(not(reifydb_single_threaded))]
		if let Some(registry) = self.executor.remote_registry.as_ref() {
			registry.shutdown();
		}
	}

	fn backfill_cursor(&self, sources: &[ObjectId]) -> Box<dyn BackfillScan> {
		Box::new(BackfillCursor::new(self.executor.services(), sources))
	}

	fn backfill_partitioned(
		&self,
		tx: Transaction<'_>,
		sources: &BTreeMap<ObjectId, ScanPartitions>,
		batch_size: NonZeroU64,
		order: ScanOrder,
		consume: &mut ConsumeChange<'_>,
	) -> Result<(), ValueError> {
		run_partitioned(self.executor.services(), tx, sources, batch_size, order, |_, change, layout| {
			consume(change, layout)
		})
	}

	fn series_bucket_rows(
		&self,
		admin: &mut AdminTransaction,
		series: &ResolvedSeries,
		bucket: Range<u64>,
		partition: Option<&Partition>,
		tags: &[Option<u8>],
	) -> Result<Option<(Vec<Row>, RowLayout)>, ValueError> {
		let services = self.executor.services().clone();
		let memory = query_budget(&services);
		let context = Arc::new(QueryContext {
			services,
			source: None,
			batch_size: 1024,
			params: Params::None,
			symbols: SymbolTable::new(),
			identity: IdentityId::system(),
			memory,
			statement: admin.context().statement,
			io: None,
			returning: None,
		});
		let mut tx = Transaction::Admin(admin);
		let mut ctx = (*context).clone();
		let mut rows = Vec::new();
		let mut layout = None;
		for tag in tags {
			let mut scan = SeriesScanNode::new(
				series.clone(),
				Some(bucket.start),
				Some(bucket.end),
				*tag,
				partition.cloned(),
				Arc::clone(&context),
			)?
			.keep_dictionary_ids();
			while let Some(row) = match scan.next(&mut tx, &mut ctx)? {
				Next::Row(row) => Some(row),
				Next::Done => None,
				Next::Pending(wait) => {
					panic!("volcano returned pending {wait:?} without an async shell")
				}
			} {
				rows.push(row);
			}
			if layout.is_none() {
				layout = Some(scan.layout().clone());
			}
		}
		Ok(layout.filter(|_| !rows.is_empty()).map(|layout| (rows, layout)))
	}

	#[cfg(feature = "column")]
	fn sealed_series_block(
		&self,
		txn: &mut Transaction<'_>,
		series: &Series,
		block: &ColumnBlock,
	) -> Result<Vec<(TaggedKey, EncodedBytes)>, ValueError> {
		sealed_series_block(self.executor.services(), txn, series, block)
	}

	#[cfg(not(feature = "column"))]
	fn sealed_series_block(
		&self,
		_txn: &mut Transaction<'_>,
		series: &Series,
		block: &ColumnBlock,
	) -> Result<Vec<(TaggedKey, EncodedBytes)>, ValueError> {
		internal_err!(
			"series {} has sealed block {:?} but the engine was built without the column feature",
			series.name,
			block.id
		)
	}

	fn release_ring_rows(
		&self,
		catalog: &Catalog,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		ring: &mut Ring,
		requests: &[(Option<Partition>, Vec<RowNumber>)],
	) -> Result<Vec<Vec<Option<EncodedBytes>>>, ValueError> {
		release_ring_rows(catalog, txn, ringbuffer, ring, requests)
	}

	fn save_ring(
		&self,
		catalog: &Catalog,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		ring: &Ring,
	) -> Result<(), ValueError> {
		save_ring(catalog, txn, ringbuffer, ring)
	}

	fn forget_empty_partitions(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
		partitions: Vec<Partition>,
	) -> Result<(), ValueError> {
		forget_empty_partitions(txn, storage, partitions)
	}
}
