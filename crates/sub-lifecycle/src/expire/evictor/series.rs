// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::shape::RowFamily;
#[cfg(not(feature = "column"))]
use reifydb_core::internal_err;
use reifydb_core::{
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		id::buffer::SeriesId,
		ringbuffer::EvictionVisibility,
		series::{Series, SeriesPartitionMetadata},
		storage::StorageId,
	},
	key::{
		any::TaggedKey,
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
	lifecycle::class::InstantFloor,
};
#[cfg(feature = "column")]
use reifydb_engine::vm::volcano::scan::column_sealed::sealed_series_block;
use reifydb_flow::writer::series::{SeriesDeleteTally, apply_series_metadata_after_delete};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, partition::Partition},
};
use tracing::{instrument, warn};

use crate::expire::{
	evictor::{Evictor, EvictorState, TickStats, remove_expired},
	scan,
};

impl Evictor {
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::series", level = "debug", skip_all)]
	pub(crate) fn evict_series(
		&self,
		state: &mut EvictorState,
		id: SeriesId,
		eviction: EvictionVisibility,
		expiry_floor: InstantFloor,
		batch_size: usize,
		budget: &mut u64,
		stats: &mut TickStats,
	) -> Result<(), ValueError> {
		loop {
			if *budget == 0 {
				return Ok(());
			}
			let (rows, drained) = self.evict_series_batch(state, id, eviction, expiry_floor, batch_size)?;
			stats.rows_expired += rows;
			if rows > 0 || !drained {
				*budget -= 1;
			}
			if drained {
				break;
			}
		}
		if *budget == 0 {
			return Ok(());
		}
		let rows = self.evict_series_blocks(id, eviction, expiry_floor)?;
		stats.rows_expired += rows;
		if rows > 0 {
			*budget -= 1;
		}
		Ok(())
	}

	#[instrument(name = "lifecycle::expire::evict::series_blocks", level = "trace", skip_all)]
	fn evict_series_blocks(
		&self,
		id: SeriesId,
		eviction: EvictionVisibility,
		expiry_floor: InstantFloor,
	) -> Result<u64, ValueError> {
		let catalog = self.engine.catalog();
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		let Some(series) = catalog.find_series(&mut Transaction::Admin(&mut admin), id)? else {
			return Ok(0);
		};
		let expired: Vec<ColumnBlock> = catalog
			.list_column_blocks_for_series(&mut Transaction::Admin(&mut admin), id)?
			.into_iter()
			.filter(|block| block.newest_updated_at < expiry_floor.instant())
			.collect();
		if expired.is_empty() {
			return Ok(0);
		}

		let mut dropped_by_partition: HashMap<Partition, u64> = HashMap::new();
		for block in &expired {
			if matches!(eviction, EvictionVisibility::Visible) {
				self.retract_sealed_rows(&mut admin, &series, block)?;
			}
			catalog.drop_column_block(&mut admin, block.id)?;
			let ColumnBlockSource::Series {
				partition,
				..
			} = block.source.clone();
			*dropped_by_partition.entry(partition.unwrap_or_default()).or_default() += block.row_count;
		}
		let dropped = dropped_by_partition.values().sum();
		let (partitions, counts): (Vec<Partition>, Vec<u64>) = dropped_by_partition.into_iter().unzip();
		let found = catalog.find_series_metadata(&mut Transaction::Admin(&mut admin), id, &partitions)?;
		let updates: Vec<_> = partitions
			.into_iter()
			.zip(counts)
			.zip(found)
			.filter_map(|((partition, count), metadata)| {
				let mut metadata = metadata?;
				lower_row_count(&mut metadata, count);
				let change = move |latest: &mut SeriesPartitionMetadata| -> Result<(), ValueError> {
					lower_row_count(latest, count);
					Ok(())
				};
				Some((partition, metadata, change))
			})
			.collect();
		catalog.update_series_metadata_rebased_txn(&mut Transaction::Admin(&mut admin), id, updates)?;
		admin.commit()?;
		Ok(dropped)
	}

	#[cfg(feature = "column")]
	fn retract_sealed_rows(
		&self,
		admin: &mut AdminTransaction,
		series: &Series,
		block: &ColumnBlock,
	) -> Result<(), ValueError> {
		let services = self.engine.services();
		let rows = sealed_series_block(&services, &mut Transaction::Admin(&mut *admin), series, block)?;
		admin.remove(rows.into_iter().map(|(key, bytes)| (key, Some(bytes))).collect())
	}

	#[cfg(not(feature = "column"))]
	fn retract_sealed_rows(
		&self,
		_admin: &mut AdminTransaction,
		series: &Series,
		block: &ColumnBlock,
	) -> Result<(), ValueError> {
		internal_err!(
			"series {} has sealed column block {} to retract, but the column feature is off",
			series.name,
			block.id
		)
	}

	#[instrument(name = "lifecycle::expire::evict::series_batch", level = "trace", skip_all)]
	fn evict_series_batch(
		&self,
		state: &mut EvictorState,
		id: SeriesId,
		eviction: EvictionVisibility,
		expiry_floor: InstantFloor,
		batch_size: usize,
	) -> Result<(u64, bool), ValueError> {
		let storage = StorageId::Series(id);
		let catalog = self.engine.catalog();
		let mut txn = self.engine.begin_command(IdentityId::system())?;

		let Some(series) = catalog.find_series(&mut Transaction::Command(&mut txn), id)? else {
			txn.rollback()?;
			state.clear_cursors(storage);
			return Ok((0, true));
		};
		let partitioned = !series.partition_by.is_empty();
		let keyspace = if partitioned {
			PartitionedSeriesRowKeyRange::full_scan(storage)
		} else {
			SeriesRowKeyRange::full_scan(storage, None)
		};
		let cursor_key = (storage, scan::keyspace_start(&keyspace));

		let (expired, drained) = self.expired_batch(
			state,
			&mut txn,
			&cursor_key,
			&keyspace,
			RowFamily::Series,
			expiry_floor,
			batch_size,
		)?;
		if expired.is_empty() {
			txn.rollback()?;
			return Ok((0, drained));
		}

		let deleted = expired.len() as u64;
		let mut deleted_by_partition: HashMap<Partition, SeriesDeleteTally> = HashMap::new();
		for key in &expired {
			let (partition, key_value) = match key {
				TaggedKey::PartitionedSeriesRow(key) => (key.partition.clone(), key.key),
				TaggedKey::SeriesRow(key) => (Partition::default(), key.key),
				_ => (Partition::default(), 0),
			};
			deleted_by_partition.entry(partition).or_default().record(key_value);
		}
		remove_expired(&mut txn, &expired, eviction)?;
		let (partitions, tallies): (Vec<Partition>, Vec<SeriesDeleteTally>) =
			deleted_by_partition.into_iter().unzip();
		let found =
			catalog.find_series_metadata(&mut Transaction::Command(&mut txn), series.id, &partitions)?;
		let updates: Vec<_> = partitions
			.into_iter()
			.zip(tallies)
			.zip(found)
			.filter_map(|((partition, tally), metadata)| {
				let mut metadata = metadata?;
				apply_series_metadata_after_delete(&mut metadata, &tally);
				let change = move |latest: &mut SeriesPartitionMetadata| -> Result<(), ValueError> {
					apply_series_metadata_after_delete(latest, &tally);
					Ok(())
				};
				Some((partition, metadata, change))
			})
			.collect();
		catalog.update_series_metadata_rebased_txn(&mut Transaction::Command(&mut txn), series.id, updates)?;
		txn.commit()?;
		Ok((deleted, drained))
	}
}

fn lower_row_count(metadata: &mut SeriesPartitionMetadata, count: u64) {
	metadata.row_count = metadata.row_count.saturating_sub(count);
	if metadata.row_count == 0 {
		metadata.oldest_key = 0;
		metadata.newest_key = 0;
	}
}
