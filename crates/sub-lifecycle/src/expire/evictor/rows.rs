// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_codec::row::shape::RowFamily;
use reifydb_core::retry::is_conflict;
use reifydb_engine::{
	partition::forget_empty_partitions,
	vm::instruction::dml::primary_key::{PrimaryKeyIndex, get_primary_key},
};
use reifydb_model::{
	interface::catalog::{ringbuffer::EvictionVisibility, storage::StorageId},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{RowKey, partitioned::PartitionedRowKey},
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
	lifecycle::class::{InstantFloor, LifecycleClass},
};
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, partition::Partition},
};
use tracing::{instrument, warn};

use crate::expire::{
	evictor::{Evictor, EvictorState, TickStats, remove_expired},
	scan,
};

const FORGET_ATTEMPTS: u32 = 3;

fn partition_of(key: &TaggedKey) -> Option<Partition> {
	match key {
		TaggedKey::PartitionedRow(row) => Some(row.partition.clone()),
		_ => None,
	}
}

impl Evictor {
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::rows", level = "trace", skip_all)]
	pub(crate) fn evict_rows(
		&self,
		state: &mut EvictorState,
		storage: StorageId,
		family: RowFamily,
		eviction: EvictionVisibility,
		expiry_floor: InstantFloor,
		batch_size: usize,
		budget: &mut u64,
		stats: &mut TickStats,
	) -> Result<(), ValueError> {
		let keyspaces = match family {
			RowFamily::Series => [
				SeriesRowKeyRange::full_scan(storage, None),
				PartitionedSeriesRowKeyRange::full_scan(storage),
			],
			_ => [RowKey::full_scan(storage), PartitionedRowKey::full_scan(storage)],
		};

		for keyspace in keyspaces {
			loop {
				if *budget == 0 {
					return Ok(());
				}
				let (rows, drained) = self.evict_rows_batch(
					state,
					storage,
					family,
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

	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::rows_batch", level = "trace", skip_all)]
	fn evict_rows_batch(
		&self,
		state: &mut EvictorState,
		storage: StorageId,
		family: RowFamily,
		eviction: EvictionVisibility,
		expiry_floor: InstantFloor,
		batch_size: usize,
		keyspace: &TaggedKeyBoundRange,
	) -> Result<(u64, bool), ValueError> {
		let cursor_key = (storage, scan::keyspace_start(keyspace));
		let mut txn = self.engine.begin_command(IdentityId::system())?;

		if !self.row_owner_exists(&mut txn, storage)? {
			txn.rollback()?;
			state.clear_cursors(storage);
			return Ok((0, true));
		}

		let (expired, drained) =
			self.expired_batch(state, &mut txn, &cursor_key, keyspace, family, expiry_floor, batch_size)?;
		if expired.is_empty() {
			txn.rollback()?;
			return Ok((0, drained));
		}

		let rows = expired.len() as u64;
		self.remove_primary_key_entries(&mut txn, storage, eviction, &expired)?;
		remove_expired(&mut txn, &expired, eviction)?;
		txn.commit()?;
		self.forget_emptied_partitions(storage, &expired)?;
		Ok((rows, drained))
	}

	fn forget_emptied_partitions(&self, storage: StorageId, expired: &[TaggedKey]) -> Result<(), ValueError> {
		let touched: BTreeSet<Partition> = expired.iter().filter_map(partition_of).collect();
		if touched.is_empty() {
			return Ok(());
		}
		for _ in 0..FORGET_ATTEMPTS {
			let mut txn = self.engine.begin_command(IdentityId::system())?;
			forget_empty_partitions(&mut Transaction::Command(&mut txn), storage, touched.iter().cloned())?;
			match txn.commit() {
				Err(error) if is_conflict(&error) => continue,
				other => return other.map(|_| ()),
			}
		}
		self.plane.record_abandoned_partition_cleanup(LifecycleClass::RowTtl);
		Ok(())
	}

	fn remove_primary_key_entries(
		&self,
		txn: &mut CommandTransaction,
		storage: StorageId,
		eviction: EvictionVisibility,
		expired: &[TaggedKey],
	) -> Result<(), ValueError> {
		let StorageId::Table(id) = storage else {
			return Ok(());
		};
		let catalog = self.engine.catalog();
		let mut tx = Transaction::Command(&mut *txn);
		let Some(table) = catalog.find_table(&mut tx, id)? else {
			return Ok(());
		};
		let Some(pk) = get_primary_key(&catalog, &mut tx, &table)? else {
			return Ok(());
		};
		let mut index = PrimaryKeyIndex::new(&pk);
		for row in tx.get(expired)?.into_iter().flatten() {
			index.remove(&catalog, &mut tx, &table, &row.bytes)?;
		}
		match eviction {
			EvictionVisibility::Visible => index.write(&mut tx),
			EvictionVisibility::Silent => index.write_silent(txn),
		}
	}
}
