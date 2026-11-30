// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::{key::encoded::EncodedKey, row::shape::RowFamily};
use reifydb_core::{
	event::row::RowsExpiredEvent,
	interface::{
		WithEventBus,
		catalog::{
			config::{ConfigKey, GetConfig},
			id::{RingBufferId, SeriesId},
			ringbuffer::EvictionVisibility,
			series::SeriesPartitionMetadata,
			storage::StorageId,
		},
		store::classify_range,
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{PartitionedRowKey, RowKey},
		series::{PartitionedSeriesRowKeyRange, SeriesRowKeyRange},
	},
	lifecycle::{
		class::{Floor, FloorTerm, InstantFloor, LifecycleClass},
		metrics::LifecycleMetrics,
		progress::Progress,
		task::LifecycleTask,
	},
	retry::is_conflict,
	ring::Ring,
	row::Ttl,
};
use reifydb_engine::{
	engine::StandardEngine,
	transaction::operation::ringbuffer::{release_ring_rows, ringbuffer_key, save_ring},
	vm::instruction::dml::primary_key::{PrimaryKeyIndex, get_primary_key},
};
use reifydb_flow::writer::series::{SeriesDeleteTally, apply_series_metadata_after_delete};
use reifydb_store_multi::{MultiStore, store::StandardMultiStore};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	value::{
		datetime::DateTime, duration::Duration, identity::IdentityId, partition::Partition,
		row_number::RowNumber,
	},
};
use tracing::{debug, instrument, warn};

use crate::{
	expire::{scan, scan::ExpiryCursor},
	plane::LifecyclePlane,
};

type CursorKey = (StorageId, EncodedKey);

const EVICT_CONSECUTIVE_FAILURE_LIMIT: u32 = 5;

#[derive(Default)]
pub struct EvictorState {
	running: bool,
	cursors: HashMap<CursorKey, TaggedKey>,
	expiry_cursors: HashMap<CursorKey, ExpiryCursor>,
	resume: Option<StorageId>,
	failures: HashMap<StorageId, u32>,
}

impl EvictorState {
	fn clear_cursors(&mut self, storage: StorageId) {
		self.cursors.retain(|key, _| key.0 != storage);
		self.expiry_cursors.retain(|key, _| key.0 != storage);
	}

	fn record_failure(&mut self, storage: StorageId, error: &ValueError, budget: &mut u64, tally: &mut ClassTally) {
		if is_conflict(error) {
			debug!(?storage, "expire conflicted; retrying next tick");
			self.clear_cursors(storage);
			*budget = budget.saturating_sub(1);
			tally.backlog += 1;
			return;
		}
		let failures = self.failures.entry(storage).or_default();
		*failures += 1;
		if *failures >= EVICT_CONSECUTIVE_FAILURE_LIMIT {
			panic!("expire failed {failures} consecutive times for storage {storage:?}: {error}");
		}
		warn!(?storage, failures = *failures, error = %error, "expire failed; resetting cursors, retrying next tick");
		self.clear_cursors(storage);
		*budget = budget.saturating_sub(1);
	}
}

#[derive(Default)]
struct ClassTally {
	rows: u64,
	backlog: u64,
}

#[derive(Default)]
struct TickStats {
	objects_scanned: u64,
	objects_skipped: u64,
	rows_expired: u64,
}

pub struct Evictor {
	engine: StandardEngine,
	plane: LifecyclePlane,
	store: StandardMultiStore,
}

impl Evictor {
	pub fn new(engine: StandardEngine) -> Self {
		let plane = LifecyclePlane::for_engine(&engine, LifecycleMetrics::new());
		Self::with_plane(engine, plane)
	}

	pub fn with_plane(engine: StandardEngine, plane: LifecyclePlane) -> Self {
		let store = match engine.multi_owned().store() {
			MultiStore::Standard(store) => store.clone(),
		};
		Self {
			engine,
			plane,
			store,
		}
	}

	pub fn plane(&self) -> &LifecyclePlane {
		&self.plane
	}

	#[instrument(name = "lifecycle::expire::evict::tick", level = "debug", skip_all, fields(class = %target))]
	fn run_tick(&self, state: &mut EvictorState, target: LifecycleClass, now: DateTime) -> Progress {
		if state.running {
			debug!("expire tick already in progress, skipping");
			return Progress::Exhausted;
		}
		state.running = true;

		let catalog = self.engine.catalog();
		let batch_size = catalog.get_config_uint8(ConfigKey::ExpireBatchSize) as usize;
		let mut budget = catalog.get_config_uint8(ConfigKey::ExpireMaxBatchesPerTick);
		let mut stats = TickStats::default();

		let mut tally = ClassTally::default();
		let mut unvisited_eligible = false;

		let mut eligible: Vec<(StorageId, Ttl)> = catalog
			.list_row_settings()
			.into_iter()
			.filter_map(|(storage, settings)| {
				let ttl = settings.ttl?;
				(LifecycleClass::RowTtl == target && !matches!(storage, StorageId::View(_)))
					.then_some((storage, ttl))
			})
			.collect();

		eligible.sort_unstable_by_key(|(storage, _)| *storage);

		let start = state
			.resume
			.and_then(|last| eligible.iter().position(|(storage, _)| *storage > last))
			.unwrap_or(0);
		let mut resume_after = None;

		for offset in 0..eligible.len() {
			if budget == 0 {
				unvisited_eligible = true;
				break;
			}
			let (storage, ttl) = &eligible[(start + offset) % eligible.len()];
			let storage = *storage;
			let Some((expiry_floor, _)) = self.instant_floor(now, ttl) else {
				stats.objects_skipped += 1;
				resume_after = Some(storage);
				continue;
			};

			stats.objects_scanned += 1;
			let expired_before = stats.rows_expired;
			match self.evict_storage(state, storage, expiry_floor, batch_size, &mut budget, &mut stats) {
				Ok(()) => {
					state.failures.remove(&storage);
				}
				Err(e) => state.record_failure(storage, &e, &mut budget, &mut tally),
			}

			tally.rows += stats.rows_expired - expired_before;
			if state.cursors.keys().any(|key| key.0 == storage) {
				tally.backlog += 1;
			}
			resume_after = Some(storage);
		}

		state.resume = if unvisited_eligible {
			resume_after
		} else {
			None
		};

		let backlog = tally.backlog + u64::from(unvisited_eligible);
		self.plane.record_reclamation(target, self.class_floor(&eligible, now), tally.rows, backlog);
		let budget_exhausted = budget == 0;
		if budget_exhausted {
			self.plane.record_budget_exhausted(target);
		}

		if stats.rows_expired > 0 {
			debug!(
				objects_scanned = stats.objects_scanned,
				objects_skipped = stats.objects_skipped,
				rows_expired = stats.rows_expired,
				"expire tick completed"
			);
		}
		self.engine.event_bus().emit(RowsExpiredEvent::new(
			stats.objects_scanned,
			stats.objects_skipped,
			stats.rows_expired,
			0,
			HashMap::new(),
			HashMap::new(),
		));
		state.running = false;

		if budget_exhausted && (tally.backlog > 0 || unvisited_eligible) {
			Progress::Yielded
		} else {
			Progress::Exhausted
		}
	}

	fn class_floor(&self, eligible: &[(StorageId, Ttl)], now: DateTime) -> Option<(Floor, FloorTerm)> {
		let mut floor: Option<(Floor, FloorTerm)> = None;
		for (_, ttl) in eligible {
			let Some((expiry_floor, binding)) = self.instant_floor(now, ttl) else {
				continue;
			};
			floor = Some(match floor {
				Some(held) if held.0.monotonic_key() <= expiry_floor.raw() => held,
				_ => (Floor::Instant(expiry_floor.instant()), binding),
			});
		}
		floor
	}

	fn instant_floor(&self, now: DateTime, ttl: &Ttl) -> Option<(InstantFloor, FloorTerm)> {
		let (floor, binding) =
			self.plane.cutoff_with_binding(LifecycleClass::RowTtl, now, Some(ttl.duration))?;
		Some((InstantFloor(floor.instant()?), binding))
	}

	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::object", level = "debug", skip_all)]
	fn evict_storage(
		&self,
		state: &mut EvictorState,
		storage: StorageId,
		expiry_floor: InstantFloor,
		batch_size: usize,
		budget: &mut u64,
		stats: &mut TickStats,
	) -> Result<(), ValueError> {
		let eviction = self.ttl_eviction(storage)?;
		match storage {
			StorageId::Table(_) => self.evict_rows(
				state,
				storage,
				RowFamily::Table,
				eviction,
				expiry_floor,
				batch_size,
				budget,
				stats,
			),
			StorageId::RingBuffer(id) => {
				self.evict_ringbuffer(state, id, eviction, expiry_floor, batch_size, budget, stats)
			}
			StorageId::Series(id) => {
				self.evict_series(state, id, eviction, expiry_floor, batch_size, budget, stats)
			}
			StorageId::View(_) | StorageId::Queue(_) => Ok(()),
		}
	}

	fn ttl_eviction(&self, storage: StorageId) -> Result<EvictionVisibility, ValueError> {
		let mut txn = self.engine.begin_command(IdentityId::system())?;
		let eviction = self.engine.catalog().find_ttl_eviction(&mut Transaction::Command(&mut txn), storage);
		txn.rollback()?;
		eviction
	}

	fn row_owner_exists(&self, txn: &mut CommandTransaction, storage: StorageId) -> Result<bool, ValueError> {
		let catalog = self.engine.catalog();
		Ok(match storage {
			StorageId::Table(id) => catalog.find_table(&mut Transaction::Command(&mut *txn), id)?.is_some(),
			StorageId::View(id) => catalog.find_view(&mut Transaction::Command(&mut *txn), id)?.is_some(),
			StorageId::RingBuffer(id) => {
				catalog.find_ringbuffer(&mut Transaction::Command(&mut *txn), id)?.is_some()
			}
			StorageId::Series(id) => {
				catalog.find_series(&mut Transaction::Command(&mut *txn), id)?.is_some()
			}
			StorageId::Queue(id) => catalog.find_queue(&mut Transaction::Command(&mut *txn), id)?.is_some(),
		})
	}

	#[allow(clippy::too_many_arguments)]
	fn expired_batch(
		&self,
		state: &mut EvictorState,
		txn: &mut CommandTransaction,
		cursor_key: &CursorKey,
		keyspace: &TaggedKeyBoundRange,
		family: RowFamily,
		expiry_floor: InstantFloor,
		batch_size: usize,
	) -> Result<(Vec<TaggedKey>, bool), ValueError> {
		if let (Some(persistent), Some(kind)) = (self.store.persistent(), classify_range(&keyspace.encode())) {
			let scan = scan::scan_expired_indexed(
				txn,
				persistent,
				kind,
				family,
				expiry_floor,
				state.expiry_cursors.get(cursor_key),
				batch_size,
			)?;
			let drained = match scan.next_cursor {
				Some(cursor) => {
					state.expiry_cursors.insert(cursor_key.clone(), cursor);
					false
				}
				None => true,
			};
			return Ok((scan.expired, drained));
		}

		let range = scan::resume_range(keyspace, state.cursors.get(cursor_key));
		let result = scan::scan_expired(txn, range, family, expiry_floor, batch_size)?;
		let drained = advance_cursor(state, cursor_key.clone(), result.next_cursor);
		Ok((result.expired.into_iter().map(|row| row.key).collect(), drained))
	}

	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::rows", level = "debug", skip_all)]
	fn evict_rows(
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

	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::ringbuffer", level = "debug", skip_all)]
	fn evict_ringbuffer(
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

		let mut groups: HashMap<Option<Partition>, Vec<RowNumber>> = HashMap::new();
		for key in &expired {
			match key {
				TaggedKey::PartitionedRow(decoded) => {
					groups.entry(Some(decoded.partition)).or_default().push(decoded.row)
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
				.map(|(&row, _)| ringbuffer_key(&ringbuffer, partition, row))
				.collect();
			remove_expired(&mut txn, &keys, eviction)?;
			evicted += keys.len() as u64;
		}
		save_ring(&catalog, &mut Transaction::Command(&mut txn), &ringbuffer, &ring)?;

		txn.commit()?;
		Ok((evicted, drained))
	}

	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "lifecycle::expire::evict::series", level = "debug", skip_all)]
	fn evict_series(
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

fn remove_expired(
	txn: &mut CommandTransaction,
	expired: &[TaggedKey],
	eviction: EvictionVisibility,
) -> Result<(), ValueError> {
	match eviction {
		EvictionVisibility::Visible => txn.remove(expired.iter().map(|key| (key.clone(), None)).collect()),
		EvictionVisibility::Silent => txn.remove_silent(expired.to_vec()),
	}
}

fn advance_cursor(state: &mut EvictorState, cursor_key: CursorKey, next: Option<TaggedKey>) -> bool {
	match next {
		Some(cursor) => {
			state.cursors.insert(cursor_key, cursor);
			false
		}
		None => {
			state.cursors.remove(&cursor_key);
			true
		}
	}
}

pub struct ExpireTask {
	evictor: Evictor,
	state: EvictorState,
	class: LifecycleClass,
}

impl ExpireTask {
	pub fn silent(engine: StandardEngine, plane: LifecyclePlane) -> Self {
		Self::for_class(engine, plane, LifecycleClass::RowTtl)
	}

	fn for_class(engine: StandardEngine, plane: LifecyclePlane, class: LifecycleClass) -> Self {
		Self {
			evictor: Evictor::with_plane(engine, plane),
			state: EvictorState::default(),
			class,
		}
	}
}

impl LifecycleTask for ExpireTask {
	fn name(&self) -> &'static str {
		match self.class {
			LifecycleClass::RowTtl => "expire-silent",
			_ => "expire",
		}
	}

	fn interval(&self) -> Duration {
		self.evictor.engine.catalog().get_config_duration(ConfigKey::ExpireInterval)
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		match self.class {
			LifecycleClass::RowTtl => &[LifecycleClass::RowTtl],
			_ => &[],
		}
	}

	#[instrument(name = "lifecycle::expire::evict::slice", level = "debug", skip_all)]
	fn run_slice(&mut self) -> Progress {
		let now = self.evictor.engine.clock().now();
		self.evictor.run_tick(&mut self.state, self.class, now)
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
