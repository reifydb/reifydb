// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	collections::BTreeMap,
	num::NonZeroU64,
	ops::{ControlFlow, Range},
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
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
		change::Change,
		resolved::buffer::ResolvedSeries,
	},
	key::any::TaggedKey,
	ring::Ring,
};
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

use crate::{
	backfill::{BackfillScan, ScanOrder},
	bulk_insert::{BulkInsertResult, builder::BulkInsertBatch},
	engine::{StandardEngine, run::RunTransaction},
};

pub type ConsumeChange<'a> = dyn FnMut(Change, &RowLayout) -> Result<ControlFlow<()>, ValueError> + 'a;

pub type EphemeralSubscribeDone = Box<dyn FnOnce(Result<EphemeralSubscribeOutcome, ValueError>) + Send>;

pub trait EngineRuntime: Any + Send + Sync {
	fn rql_executor(&self) -> Arc<dyn RqlExecutor>;

	fn run(&self, transaction: RunTransaction, rql: &str, params: Params, stop: StopSignal) -> ExecutionResult;

	fn check_session(&self, tx: &mut Transaction<'_>, operation: SessionOp) -> Result<(), ValueError>;

	fn ephemeral_subscribe(
		&self,
		txn: &mut QueryTransaction,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> Result<EphemeralSubscribeOutcome, ValueError>;

	fn ephemeral_subscribe_then(
		&self,
		txn: QueryTransaction,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
		done: EphemeralSubscribeDone,
	);

	fn durable_subscription_authorize_connect(
		&self,
		txn: &mut QueryTransaction,
		namespace: &str,
		name: &str,
	) -> Result<(), ValueError>;

	fn bulk_insert(
		&self,
		engine: &StandardEngine,
		identity: IdentityId,
		batch: &BulkInsertBatch,
	) -> Result<BulkInsertResult, ValueError>;

	fn shutdown(&self);

	fn backfill_cursor(&self, sources: &[ObjectId]) -> Box<dyn BackfillScan>;

	fn backfill_partitioned(
		&self,
		tx: Transaction<'_>,
		sources: &BTreeMap<ObjectId, ScanPartitions>,
		batch_size: NonZeroU64,
		order: ScanOrder,
		consume: &mut ConsumeChange<'_>,
	) -> Result<(), ValueError>;

	fn series_bucket_rows(
		&self,
		admin: &mut AdminTransaction,
		series: &ResolvedSeries,
		bucket: Range<u64>,
		partition: Option<&Partition>,
		tags: &[Option<u8>],
	) -> Result<Option<(Vec<Row>, RowLayout)>, ValueError>;

	fn sealed_series_block(
		&self,
		txn: &mut Transaction<'_>,
		series: &Series,
		block: &ColumnBlock,
	) -> Result<Vec<(TaggedKey, EncodedBytes)>, ValueError>;

	fn release_ring_rows(
		&self,
		catalog: &Catalog,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		ring: &mut Ring,
		requests: &[(Option<Partition>, Vec<RowNumber>)],
	) -> Result<Vec<Vec<Option<EncodedBytes>>>, ValueError>;

	fn save_ring(
		&self,
		catalog: &Catalog,
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		ring: &Ring,
	) -> Result<(), ValueError>;

	fn forget_empty_partitions(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
		partitions: Vec<Partition>,
	) -> Result<(), ValueError>;
}
