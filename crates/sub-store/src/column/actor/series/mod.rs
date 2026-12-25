// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Range, sync::Arc};

use reifydb_catalog::catalog::Catalog;
use reifydb_core::retry::is_conflict;
use reifydb_engine::engine::StandardEngine;
use reifydb_extension::block_encoding::registry::BlockEncodings;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource, ColumnStats},
		id::{buffer::SeriesId, durability::Durability},
		object::ObjectId,
		series::{Series, SeriesPartitionMetadata},
		storage::StorageId,
	},
	key::{any::TaggedKey, partition::PartitionKey},
	partition::layout::PartitionLayout,
};
use reifydb_runtime::{
	actor::{
		context::Context,
		system::ActorConfig,
		timers::TimerHandle,
		traits::{Actor, Directive},
	},
	sync::waiter::WaiterHandle,
};
use reifydb_store_column::{
	block::BlockData,
	bucket::{bucket_for, is_closed},
	compress::Compressor,
	store::ColumnStore,
};
use reifydb_transaction::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value, datetime::DateTime, duration::Duration, identity::IdentityId, partition::Partition,
		value_type::ValueType,
	},
};
use tracing::debug;

use crate::column::{
	actor::{SeriesMessage, batches::system_column_schema},
	error::SubStoreError,
};

mod bucket;
mod merge;

pub struct SeriesMaterializationState {
	pub partitions: HashMap<SeriesId, Vec<(Partition, Vec<Value>)>>,
	pub unnamed_files: HashMap<(u64, u64), (DateTime, CommitVersion)>,
	_timer_handle: Option<TimerHandle>,
}

pub struct SeriesMaterializationActor {
	engine: StandardEngine,
	block_store: ColumnStore,
	compressor: Compressor,
	block_encodings: BlockEncodings,
	tick_interval: Duration,
	bucket_width: u64,
	seal_delay: Duration,
	merge_buckets: u64,
	merge_file_delay: Duration,
	ready: Arc<WaiterHandle>,
}

pub(crate) struct EncodedBlock {
	data: BlockData,
	stats: Vec<ColumnStats>,
}

#[derive(Clone, Copy)]
pub(crate) struct PartitionScope<'a> {
	partition: &'a Partition,
	values: &'a [Value],
	metadata: &'a SeriesPartitionMetadata,
}

impl SeriesMaterializationActor {
	pub fn new(
		engine: StandardEngine,
		block_store: ColumnStore,
		compressor: Compressor,
		block_encodings: BlockEncodings,
		tick_interval: Duration,
		bucket_width: u64,
		seal_delay: Duration,
		merge_buckets: u64,
		merge_file_delay: Duration,
	) -> Self {
		Self {
			engine,
			block_store,
			compressor,
			block_encodings,
			tick_interval,
			bucket_width,
			seal_delay,
			merge_buckets,
			merge_file_delay,
			ready: Arc::new(WaiterHandle::new()),
		}
	}

	pub(crate) fn ready(&self) -> Arc<WaiterHandle> {
		self.ready.clone()
	}

	pub fn block_store(&self) -> &ColumnStore {
		&self.block_store
	}

	fn run_tick(&self, state: &mut SeriesMaterializationState, _now: DateTime) {
		let mut query_txn = match self.engine.begin_query(IdentityId::system()) {
			Ok(txn) => txn,
			Err(e) => panic!("series materialization: begin_query failed: {e}"),
		};
		let catalog = self.engine.catalog();
		let now = self.now();
		let series_list = match catalog.list_series(&mut Transaction::Query(&mut query_txn)) {
			Ok(series_list) => series_list,
			Err(e) => panic!("series materialization: list_series failed: {e}"),
		};
		if let Err(e) = self.sweep_unnamed_files(state, &mut query_txn, &catalog, now) {
			panic!("series materialization: sweeping unnamed block files failed: {e}");
		}
		state.partitions.clear();
		for series in series_list {
			if series.id.durability() == Durability::Volatile {
				continue;
			}
			if let Err(e) = skip_on_conflict(self.materialize_series_buckets(
				state,
				&mut query_txn,
				&catalog,
				&series,
				now,
			)) {
				panic!(
					"series materialization failed for series {:?} ({}): {e}",
					series.id, series.name
				);
			}
		}
	}

	#[inline]
	fn now(&self) -> DateTime {
		self.engine.clock().now()
	}

	fn materialize_series_buckets(
		&self,
		state: &mut SeriesMaterializationState,
		query_txn: &mut QueryTransaction,
		catalog: &Catalog,
		series: &Series,
		now: DateTime,
	) -> Result<(), ValueError> {
		let partitions = self.partitions_of(state, query_txn, series)?;
		let ids: Vec<Partition> = partitions.iter().map(|(partition, _)| partition.clone()).collect();
		let found = catalog.find_series_metadata(&mut Transaction::Query(&mut *query_txn), series.id, &ids)?;
		for ((partition, partition_values), metadata) in partitions.into_iter().zip(found) {
			let Some(metadata) = metadata else {
				continue;
			};
			if metadata.row_count == 0 {
				self.drop_partition_blocks(series, partition)?;
				continue;
			}
			let first = bucket_for(metadata.oldest_key, self.bucket_width);
			let last = bucket_for(metadata.newest_key, self.bucket_width);
			let live = first.start..last.end;
			if metadata.dirty_from_key < live.start || metadata.dirty_to_key > live.end {
				self.drop_blocks_outside(series, partition.clone(), live.clone())?;
			}
			let dirty = metadata.dirty_from_key.max(live.start)..metadata.dirty_to_key.min(live.end);
			let mut deferred = false;
			let scope = PartitionScope {
				partition: &partition.clone(),
				values: &partition_values,
				metadata: &metadata,
			};
			if !dirty.is_empty() {
				let tags = self.bucket_scan_tags(&mut Transaction::Query(&mut *query_txn), series)?;
				let mut from = bucket_for(dirty.start, self.bucket_width).start;
				while let Some(key) = self.next_live_key(
					&mut Transaction::Query(&mut *query_txn),
					series,
					scope.partition,
					&tags,
					from..dirty.end,
				)? {
					let bucket = bucket_for(key, self.bucket_width);
					from = bucket.end;
					if !is_closed(&bucket, series, scope.metadata, now, self.seal_delay) {
						deferred = true;
						continue;
					}
					if !self.materialize_bucket(series, scope, &bucket, now)? {
						deferred = true;
					}
				}
			}
			if !deferred {
				self.clear_dirty_mark(series, partition, &metadata)?;
			}
			self.merge_windows(series, scope, now)?;
		}
		Ok(())
	}

	fn drop_partition_blocks(&self, series: &Series, partition: Partition) -> Result<(), ValueError> {
		if self.drop_blocks_outside(series, partition.clone(), 0..0)? {
			self.reset_dirty_mark(series, partition.clone())?;
		}
		skip_on_conflict(self.forget_empty_partition(series, partition))
	}

	fn forget_empty_partition(&self, series: &Series, partition: Partition) -> Result<(), ValueError> {
		if series.partition_by.is_empty() {
			return Ok(());
		}
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		if !self.stage_partition_removal(&mut admin, series, partition)? {
			return Ok(());
		}
		commit_admin(admin)
	}

	fn stage_partition_removal(
		&self,
		admin: &mut AdminTransaction,
		series: &Series,
		partition: Partition,
	) -> Result<bool, ValueError> {
		admin.mark_partition_read(StorageId::Series(series.id), partition.clone())?;
		let catalog = self.engine.catalog();
		let mut tx = Transaction::Admin(admin);
		let found = catalog.find_series_metadata(&mut tx, series.id, &[partition.clone()])?.pop().flatten();
		if found.is_none_or(|metadata| metadata.row_count != 0) {
			return Ok(false);
		}
		tx.remove(vec![(PartitionKey::new(ObjectId::Series(series.id), partition).into(), None)])?;
		Ok(true)
	}

	fn drop_blocks_outside(
		&self,
		series: &Series,
		partition: Partition,
		live: Range<u64>,
	) -> Result<bool, ValueError> {
		let stored_partition = if series.partition_by.is_empty() {
			None
		} else {
			Some(partition)
		};
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		let catalog = self.engine.catalog();
		let stale: Vec<ColumnBlock> = catalog
			.list_column_blocks_for_series(&mut Transaction::Admin(&mut admin), series.id)?
			.into_iter()
			.filter(|block| {
				let ColumnBlockSource::Series {
					partition,
					start,
					end,
					..
				} = block.source.clone();
				partition == stored_partition && (end <= live.start || start >= live.end)
			})
			.collect();
		if stale.is_empty() {
			return Ok(false);
		}
		for block in &stale {
			catalog.drop_column_block(&mut admin, block.id)?;
		}
		commit_admin(admin)?;
		Ok(true)
	}

	fn reset_dirty_mark(&self, series: &Series, partition: Partition) -> Result<(), ValueError> {
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		let catalog = self.engine.catalog();
		let mut tx = Transaction::Admin(&mut admin);
		let Some(mut metadata) =
			catalog.find_series_metadata(&mut tx, series.id, &[partition.clone()])?.pop().flatten()
		else {
			return Ok(());
		};
		if metadata.dirty_from_key == u64::MAX && metadata.dirty_to_key == 0 {
			return Ok(());
		}
		metadata.dirty_from_key = u64::MAX;
		metadata.dirty_to_key = 0;
		let change = |latest: &mut SeriesPartitionMetadata| -> Result<(), ValueError> {
			latest.dirty_from_key = u64::MAX;
			latest.dirty_to_key = 0;
			Ok(())
		};
		catalog.update_series_metadata_rebased_txn(&mut tx, series.id, vec![(partition, metadata, change)])?;
		commit_admin(admin)
	}

	fn clear_dirty_mark(
		&self,
		series: &Series,
		partition: Partition,
		observed: &SeriesPartitionMetadata,
	) -> Result<(), ValueError> {
		if observed.dirty_from_key >= observed.dirty_to_key {
			return Ok(());
		}
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		let catalog = self.engine.catalog();
		let mut tx = Transaction::Admin(&mut admin);
		let Some(mut metadata) =
			catalog.find_series_metadata(&mut tx, series.id, &[partition.clone()])?.pop().flatten()
		else {
			return Ok(());
		};
		if !unchanged_since_scan(&metadata, observed) {
			return Ok(());
		}
		metadata.dirty_from_key = u64::MAX;
		metadata.dirty_to_key = 0;
		let observed = observed.clone();
		let change = move |latest: &mut SeriesPartitionMetadata| -> Result<(), ValueError> {
			if unchanged_since_scan(latest, &observed) {
				latest.dirty_from_key = u64::MAX;
				latest.dirty_to_key = 0;
			}
			Ok(())
		};
		catalog.update_series_metadata_rebased_txn(&mut tx, series.id, vec![(partition, metadata, change)])?;
		commit_admin(admin)
	}

	fn partitions_of(
		&self,
		state: &mut SeriesMaterializationState,
		query_txn: &mut QueryTransaction,
		series: &Series,
	) -> Result<Vec<(Partition, Vec<Value>)>, ValueError> {
		if let Some(cached) = state.partitions.get(&series.id) {
			return Ok(cached.clone());
		}
		let partitions = if series.partition_by.is_empty() {
			vec![(Partition::default(), Vec::new())]
		} else {
			self.read_partition_registry(query_txn, series)?
		};
		state.partitions.insert(series.id, partitions.clone());
		Ok(partitions)
	}

	fn read_partition_registry(
		&self,
		query_txn: &mut QueryTransaction,
		series: &Series,
	) -> Result<Vec<(Partition, Vec<Value>)>, ValueError> {
		let mut partitions = Vec::new();
		let layout = PartitionLayout::of(&series.columns, &series.partition_by);
		let mut tx = Transaction::Query(query_txn);
		let stream = tx.range(PartitionKey::full_scan(ObjectId::Series(series.id)), RangeScope::All, 1024)?;
		for entry in stream {
			let entry = entry?;
			if let TaggedKey::Partition(key) = entry.key {
				let values = layout.values(&key.partition)?;
				partitions.push((key.partition, values));
			}
		}
		Ok(partitions)
	}
}

fn skip_on_conflict(result: Result<(), ValueError>) -> Result<(), ValueError> {
	match result {
		Err(e) if is_conflict(&e) => Ok(()),
		other => other,
	}
}

fn unchanged_since_scan(current: &SeriesPartitionMetadata, observed: &SeriesPartitionMetadata) -> bool {
	current == observed
}

fn commit_admin(mut admin: AdminTransaction) -> Result<(), ValueError> {
	admin.commit()?;
	Ok(())
}

fn scan_output_schema(series: &Series) -> Vec<(String, ValueType)> {
	let key_name = series.key.column().to_string();
	let key_ty = series
		.columns
		.iter()
		.find(|c| c.name == key_name)
		.map(|c| c.constraint.get_type())
		.unwrap_or(ValueType::Uint64);

	let system = system_column_schema(!series.partition_by.is_empty());
	let mut schema = Vec::with_capacity(series.columns.len() + 1 + system.len());
	schema.push((key_name.clone(), key_ty));
	if series.tag.is_some() {
		schema.push(("tag".to_string(), ValueType::Uint8));
	}
	for col in series.data_columns() {
		schema.push((col.name.clone(), col.constraint.get_type()));
	}
	schema.extend(system);
	schema
}

fn missing_namespace(series: &Series) -> SubStoreError {
	SubStoreError::NamespaceMissing {
		namespace: series.namespace,
		series: series.id,
	}
}

impl Actor for SeriesMaterializationActor {
	type State = SeriesMaterializationState;
	type Message = SeriesMessage;

	fn init(&self, ctx: &Context<SeriesMessage>) -> SeriesMaterializationState {
		debug!(
			"SeriesMaterializationActor started (tick={:?}, width={}, seal_delay={:?})",
			self.tick_interval, self.bucket_width, self.seal_delay
		);
		let handle =
			ctx.schedule_tick(self.tick_interval, |nanos| SeriesMessage::Tick(DateTime::from_nanos(nanos)));
		self.ready.notify();
		SeriesMaterializationState {
			partitions: HashMap::new(),
			unnamed_files: HashMap::new(),
			_timer_handle: Some(handle),
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		if ctx.is_cancelled() {
			return Directive::Stop;
		}
		match msg {
			SeriesMessage::Tick(now) => self.run_tick(state, now),
			SeriesMessage::Run {
				waiter,
			} => {
				self.run_tick(state, self.now());
				waiter.notify();
			}
			SeriesMessage::Shutdown => {
				debug!("SeriesMaterializationActor shutting down");
				return Directive::Stop;
			}
		}
		Directive::Continue
	}

	fn post_stop(&self) {
		debug!("SeriesMaterializationActor stopped");
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().mailbox_capacity(64)
	}
}

#[cfg(test)]
mod tests;
