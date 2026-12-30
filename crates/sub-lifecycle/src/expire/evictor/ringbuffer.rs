// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::shape::RowFamily;
use reifydb_engine::transaction::operation::ringbuffer::{release_ring_rows, ringbuffer_key, save_ring};
use reifydb_model::{
	interface::catalog::{id::buffer::RingBufferId, ringbuffer::EvictionVisibility, storage::StorageId},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	lifecycle::class::InstantFloor,
	ring::Ring,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, partition::Partition, row_number::RowNumber},
};
use tracing::{instrument, warn};

use crate::expire::{
	evictor::{Evictor, EvictorState, TickStats, remove_expired},
	scan,
};

impl Evictor {
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::ringbuffer", level = "trace", skip_all)]
	pub(crate) fn evict_ringbuffer(
		&self,
		state: &mut EvictorState,
		id: RingBufferId,
		eviction: EvictionVisibility,
		expiry_floor: InstantFloor,
		batch_size: usize,
		budget: &mut u64,
		stats: &mut TickStats,
	) -> Result<(), ValueError> {
		let storage = StorageId::RingBuffer(id);
		for keyspace in [RowKey::full_scan(storage), PartitionedRowKey::full_scan(storage)] {
			loop {
				if *budget == 0 {
					return Ok(());
				}
				let (rows, drained) = self.evict_ringbuffer_batch(
					state,
					id,
					eviction,
					expiry_floor,
					batch_size,
					&keyspace,
				)?;
				stats.rows_expired += rows;
				if rows > 0 || !drained {
					*budget -= 1;
				}
				if drained {
					break;
				}
			}
		}
		Ok(())
	}

	#[instrument(name = "lifecycle::expire::evict::ringbuffer_batch", level = "trace", skip_all)]
	fn evict_ringbuffer_batch(
		&self,
		state: &mut EvictorState,
		id: RingBufferId,
		eviction: EvictionVisibility,
		expiry_floor: InstantFloor,
		batch_size: usize,
		keyspace: &TaggedKeyBoundRange,
	) -> Result<(u64, bool), ValueError> {
		let storage = StorageId::RingBuffer(id);
		let cursor_key = (storage, scan::keyspace_start(keyspace));
		let catalog = self.engine.catalog();
		let mut txn = self.engine.begin_command(IdentityId::system())?;

		let Some(ringbuffer) = catalog.find_ringbuffer(&mut Transaction::Command(&mut txn), id)? else {
			txn.rollback()?;
			state.clear_cursors(storage);
			return Ok((0, true));
		};

		let (expired, drained) = self.expired_batch(
			state,
			&mut txn,
			&cursor_key,
			keyspace,
			RowFamily::RingBuffer,
			expiry_floor,
			batch_size,
		)?;
		if expired.is_empty() {
			txn.rollback()?;
			return Ok((0, drained));
		}

		let mut groups: BTreeMap<Option<Partition>, Vec<RowNumber>> = BTreeMap::new();
		for key in &expired {
			match key {
				TaggedKey::PartitionedRow(decoded) => {
					groups.entry(Some(decoded.partition.clone())).or_default().push(decoded.row)
				}
				TaggedKey::Row(decoded) => groups.entry(None).or_default().push(decoded.row),
				_ => {}
			}
		}

		let mut ring = Ring::new(ringbuffer.capacity);
		let mut evicted = 0u64;
		let groups: Vec<(Option<Partition>, Vec<RowNumber>)> = groups.into_iter().collect();
		let released = release_ring_rows(
			&catalog,
			&mut Transaction::Command(&mut txn),
			&ringbuffer,
			&mut ring,
			&groups,
		)?;
		for ((partition, rows), removed) in groups.into_iter().zip(released) {
			let keys: Vec<TaggedKey> = rows
				.iter()
				.zip(removed)
				.filter(|(_, removed)| removed.is_some())
				.map(|(&row, _)| ringbuffer_key(&ringbuffer, partition.clone(), row))
				.collect();
			remove_expired(&mut txn, &keys, eviction)?;
			evicted += keys.len() as u64;
		}
		save_ring(&catalog, &mut Transaction::Command(&mut txn), &ringbuffer, &ring)?;

		txn.commit()?;
		Ok((evicted, drained))
	}
}
