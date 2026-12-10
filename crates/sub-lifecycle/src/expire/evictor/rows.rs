// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::RowFamily;
use reifydb_core::{
	interface::catalog::{ringbuffer::EvictionVisibility, storage::StorageId},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{RowKey, partitioned::PartitionedRowKey},
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
	lifecycle::class::InstantFloor,
};
use reifydb_engine::{
	partition::forget_empty_partitions,
	vm::instruction::dml::primary_key::{PrimaryKeyIndex, get_primary_key},
};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{error::ValueError, value::identity::IdentityId};
use tracing::{instrument, warn};

use crate::expire::{
	evictor::{Evictor, EvictorState, TickStats, remove_expired},
	scan,
};

impl Evictor {
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::rows", level = "debug", skip_all)]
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
		forget_empty_partitions(
			&mut Transaction::Command(&mut txn),
			storage,
			expired.iter().filter_map(|key| match key {
				TaggedKey::PartitionedRow(row) => Some(row.partition),
				_ => None,
			}),
		)?;
		txn.commit()?;
		Ok((rows, drained))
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
