// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::{key::encoded::EncodedKey, row::shape::RowFamily};
use reifydb_core::{interface::store::classify_range, retry::is_conflict};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		ringbuffer::EvictionVisibility,
		storage::StorageId,
	},
	key::{any::TaggedKey, bound::TaggedKeyBoundRange},
	lifecycle::{
		class::{Floor, FloorTerm, InstantFloor, LifecycleClass},
		progress::Progress,
		task::{LifecycleLane, LifecycleTask},
	},
	row::Ttl,
};
use reifydb_store_commit::RangeCursor;
use reifydb_store_multi::{MultiStore, store::StandardMultiStore};
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, identity::IdentityId},
};
use tracing::{debug, instrument, warn};

use crate::{
	expire::{evictor::rest::Rest, scan, scan::ExpiryCursor, watermark::EventTimeWatermarks},
	plane::LifecyclePlane,
};

mod rest;
mod ringbuffer;
mod rows;
mod series;

const EVICT_CONSECUTIVE_FAILURE_LIMIT: u32 = 5;

type CursorKey = (StorageId, EncodedKey);

#[derive(Default)]
pub struct EvictorState {
	running: bool,
	cursors: HashMap<CursorKey, TaggedKey>,
	expiry_cursors: HashMap<CursorKey, ExpiryCursor>,
	resident_cursors: HashMap<CursorKey, RangeCursor>,
	resume: Option<StorageId>,
	failures: HashMap<StorageId, u32>,
	rests: HashMap<StorageId, Rest>,
}

impl EvictorState {
	fn clear_cursors(&mut self, storage: StorageId) {
		self.cursors.retain(|key, _| key.0 != storage);
		self.expiry_cursors.retain(|key, _| key.0 != storage);
		self.resident_cursors.retain(|key, _| key.0 != storage);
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
pub(crate) struct TickStats {
	objects_scanned: u64,
	objects_skipped: u64,
	rows_expired: u64,
}

pub struct Evictor {
	engine: StandardEngine,
	plane: LifecyclePlane,
	store: StandardMultiStore,
	watermarks: EventTimeWatermarks,
}

impl Evictor {
	pub fn with_plane(engine: StandardEngine, plane: LifecyclePlane, watermarks: EventTimeWatermarks) -> Self {
		let store =
			match engine.ioc().resolve::<MultiStore>().unwrap_or_else(|err| {
				panic!("the evictor found no multi store in the ioc container: {err}")
			}) {
				MultiStore::Standard(store) => store,
			};
		Self {
			engine,
			plane,
			store,
			watermarks,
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
		let batch_size = catalog.get_config_uint64(ConfigKey::ExpireBatchSize) as usize;
		let mut budget = catalog.get_config_uint64(ConfigKey::ExpireMaxBatchesPerTick);
		let rest = catalog.get_config_bool(ConfigKey::ExpireRest);
		let mut stats = TickStats::default();

		let mut tally = ClassTally::default();
		let mut unvisited_eligible = false;

		let mut eligible = self
			.eligible(target)
			.unwrap_or_else(|e| panic!("expire tick cannot read the time domain of its objects: {e}"));

		eligible.sort_unstable_by_key(|(storage, _, _)| *storage);
		state.rests.retain(|storage, _| {
			eligible.binary_search_by_key(storage, |(eligible, _, _)| *eligible).is_ok()
		});

		let start = state
			.resume
			.and_then(|last| eligible.iter().position(|(storage, _, _)| *storage > last))
			.unwrap_or(0);
		let mut resume_after = None;

		for offset in 0..eligible.len() {
			if budget == 0 {
				unvisited_eligible = true;
				break;
			}
			let (storage, ttl, time) = &eligible[(start + offset) % eligible.len()];
			let storage = *storage;
			if state.is_resting(storage, ttl, now) {
				stats.objects_skipped += 1;
				resume_after = Some(storage);
				continue;
			}
			let Some(clock) = self.clock_for(storage, time, now) else {
				stats.objects_skipped += 1;
				resume_after = Some(storage);
				continue;
			};
			let Some((expiry_floor, _)) = self.instant_floor(clock, ttl) else {
				stats.objects_skipped += 1;
				resume_after = Some(storage);
				continue;
			};

			stats.objects_scanned += 1;
			let expired_before = stats.rows_expired;
			match self.evict_storage(state, storage, expiry_floor, batch_size, &mut budget, &mut stats) {
				Ok(()) => {
					state.failures.remove(&storage);
					if budget > 0 && rest {
						state.rest(storage, ttl, now);
					}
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
		state.running = false;

		if budget_exhausted && (tally.backlog > 0 || unvisited_eligible) {
			Progress::Yielded
		} else {
			Progress::Exhausted
		}
	}

	fn eligible(&self, target: LifecycleClass) -> Result<Vec<(StorageId, Ttl, TimeSource)>, ValueError> {
		if target != LifecycleClass::RowTtl {
			return Ok(Vec::new());
		}
		let catalog = self.engine.catalog();
		let mut txn = self.engine.begin_command(IdentityId::system())?;
		let mut eligible = Vec::new();
		for (storage, settings) in catalog.list_row_settings() {
			let Some(ttl) = settings.ttl else {
				continue;
			};
			let mut tx = Transaction::Command(&mut txn);
			let time = match storage {
				StorageId::Table(id) => catalog.find_table(&mut tx, id)?.map(|table| table.time),
				StorageId::Series(id) => catalog.find_series(&mut tx, id)?.map(|series| series.time),
				StorageId::RingBuffer(id) => {
					catalog.find_ringbuffer(&mut tx, id)?.map(|ringbuffer| ringbuffer.time)
				}
				StorageId::View(_) | StorageId::Queue(_) => None,
			};
			if let Some(time) = time {
				eligible.push((storage, ttl, time));
			}
		}
		txn.rollback()?;
		Ok(eligible)
	}

	fn clock_for(&self, storage: StorageId, time: &TimeSource, now: DateTime) -> Option<DateTime> {
		match time {
			TimeSource::Event {
				..
			} => self.watermarks.get(storage.into()),
			TimeSource::Processing => Some(now),
		}
	}

	fn class_floor(&self, eligible: &[(StorageId, Ttl, TimeSource)], now: DateTime) -> Option<(Floor, FloorTerm)> {
		let mut floor: Option<(Floor, FloorTerm)> = None;
		for (_, ttl, time) in eligible {
			if let TimeSource::Event {
				..
			} = time
			{
				continue;
			}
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
				None => {
					state.expiry_cursors.remove(cursor_key);
					true
				}
			};
			if !drained {
				return Ok((scan.expired, false));
			}
			let mut cursor = state.resident_cursors.remove(cursor_key).unwrap_or_default();
			let resident = scan::scan_expired_resident(
				txn,
				self.store.commit(),
				kind,
				family,
				expiry_floor,
				&mut cursor,
				batch_size,
			)?;
			let drained = cursor.is_exhausted();
			if !drained {
				state.resident_cursors.insert(cursor_key.clone(), cursor);
			}
			let mut expired = scan.expired;
			for key in resident.expired {
				if !expired.contains(&key) {
					expired.push(key);
				}
			}
			return Ok((expired, drained));
		}

		let range = scan::resume_range(keyspace, state.cursors.get(cursor_key));
		let result = scan::scan_expired(txn, range, family, expiry_floor, batch_size)?;
		let drained = advance_cursor(state, cursor_key.clone(), result.next_cursor);
		Ok((result.expired.into_iter().map(|row| row.key).collect(), drained))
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
	pub fn silent(engine: StandardEngine, plane: LifecyclePlane, watermarks: EventTimeWatermarks) -> Self {
		Self::for_class(engine, plane, LifecycleClass::RowTtl, watermarks)
	}

	fn for_class(
		engine: StandardEngine,
		plane: LifecyclePlane,
		class: LifecycleClass,
		watermarks: EventTimeWatermarks,
	) -> Self {
		Self {
			evictor: Evictor::with_plane(engine, plane, watermarks),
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

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Maintenance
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
		self.evictor
			.watermarks
			.persist(&self.evictor.engine)
			.unwrap_or_else(|e| panic!("expire task cannot persist event time watermarks: {e}"));
		let now = self.evictor.engine.clock().now();
		self.evictor.run_tick(&mut self.state, self.class, now)
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
