// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::shape::RowFamily;
use reifydb_core::{
	interface::catalog::{
		id::buffer::SeriesId, ringbuffer::EvictionVisibility, series::SeriesPartitionMetadata,
		storage::StorageId,
	},
	key::{
		any::TaggedKey,
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
	lifecycle::class::InstantFloor,
};
use reifydb_flow::writer::series::{SeriesDeleteTally, apply_series_metadata_after_delete};
use reifydb_transaction::transaction::Transaction;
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
				return Ok(());
			}
		}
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
				TaggedKey::PartitionedSeriesRow(key) => (key.partition, key.key),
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
