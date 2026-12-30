// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound, sync::Arc};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{pod::EncodedPodRow, queue_attempt::EncodedQueueAttemptRow},
};
use reifydb_core::retry::is_conflict;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	delta::RemoveVisibility,
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		id::{buffer::QueueId, object::ViewId},
		queue::{Queue, QueueItemStatus, decode_queue_attempt, decode_queue_item_state},
		view::View,
	},
	key::{
		any::TaggedKey,
		queue::{QueueAttemptKey, QueueItemStateKey},
		row::RowKey,
	},
	lifecycle::{
		class::{Floor, FloorTerm, LifecycleClass},
		progress::Progress,
		task::{LifecycleLane, LifecycleTask},
	},
	return_internal_error,
};
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_transaction_api::{
	multi::RangeScope,
	queue::scheduling::{counters::queue_partition_counters, remove_item_states},
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	value::{
		datetime::DateTime, duration::Duration, identity::IdentityId, partition::Partition,
		row_number::RowNumber,
	},
};
use tracing::{Span, debug, field::Empty, instrument, warn};

use crate::{
	engine::LifecycleEngine,
	expire::handoff::{HandOff, hand_off},
	plane::LifecyclePlane,
};

mod deduplication;

struct ItemCursor {
	queue: QueueId,
	partition: Partition,
	last: EncodedKey,
}

enum Sweep {
	Purge,
	HandOff,
	AttemptsOnly,
	StateOnly,
}

struct Doomed {
	row: RowNumber,
	sweep: Sweep,
}

struct Swept {
	deleted: u64,
	skipped: bool,
}

pub struct QueueExpireTask<E: LifecycleEngine = StandardEngine> {
	engine: E,
	plane: LifecyclePlane,
	clock: Clock,
	config: Arc<dyn GetConfig>,
	item_cursor: Option<ItemCursor>,
	dedup_cursor: HashMap<QueueId, TaggedKey>,
}

impl<E: LifecycleEngine> QueueExpireTask<E> {
	pub fn new(engine: E, plane: LifecyclePlane, clock: Clock, config: Arc<dyn GetConfig>) -> Self {
		Self {
			engine,
			plane,
			clock,
			config,
			item_cursor: None,
			dedup_cursor: HashMap::new(),
		}
	}

	fn queues(&self) -> Result<Vec<Queue>, ValueError> {
		let mut query_txn = self.engine.begin_query(IdentityId::system())?;
		let mut txn = Transaction::Query(&mut query_txn);
		let mut queues = self.engine.catalog().list_queues(&mut txn)?;
		queues.sort_unstable_by_key(|queue| queue.id.0);
		Ok(queues)
	}

	fn partitions(&self, queue: QueueId) -> Vec<Partition> {
		match queue_partition_counters(
			&Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			&self.engine.single_owned(),
			queue,
		) {
			Ok(counters) => counters.into_iter().map(|(partition, _)| partition).collect(),
			Err(e) => panic!("queue expire failed to list the partitions of queue {}: {}", queue.0, e),
		}
	}

	fn scan_states(
		&self,
		queue: QueueId,
		partition: Partition,
		after: Option<&EncodedKey>,
		limit: usize,
	) -> Result<Vec<(EncodedKey, RowNumber, QueueItemStatus, u32)>, ValueError> {
		let mut range = QueueItemStateKey::partition_scan(queue, &partition).encode();
		if let Some(after) = after {
			range.start = Bound::Excluded(after.clone());
		}

		let batch = self.engine.single_range(range, limit as u64)?;

		let mut states = Vec::with_capacity(batch.items.len());
		for item in &batch.items {
			let Some(key) = QueueItemStateKey::decode(&item.key) else {
				return_internal_error!(
					"queue {} partition {:?} holds an item state key that does not decode",
					queue.0,
					partition
				);
			};
			let Some(state) = decode_queue_item_state(EncodedPodRow::view(&item.bytes)) else {
				return_internal_error!(
					"queue {} partition {:?} item {} holds an item state that does not decode",
					queue.0,
					partition,
					key.row.0
				);
			};
			states.push((item.key.clone(), key.row, state.status, state.attempt));
		}

		Ok(states)
	}

	fn owning_view(&self, queue: &Queue) -> Result<Option<ViewId>, ValueError> {
		let mut query_txn = self.engine.begin_query(IdentityId::system())?;
		let mut txn = Transaction::Query(&mut query_txn);
		let view = self.engine.catalog().find_view_by_name(&mut txn, queue.namespace, &queue.name)?;
		Ok(match view {
			Some(View::Queue(view)) if view.queue == queue.id => Some(view.id),
			_ => None,
		})
	}

	fn classify(
		&self,
		queue: QueueId,
		view_owned: bool,
		row: RowNumber,
		attempt: u32,
		expiry_floor: DateTime,
	) -> Result<Option<Doomed>, ValueError> {
		let mut query_txn = self.engine.begin_query(IdentityId::system())?;
		let record = match query_txn.get(&[QueueAttemptKey::new(queue, row, attempt).into()])?.pop().flatten() {
			None => None,
			Some(stored) => match decode_queue_attempt(EncodedQueueAttemptRow::view(&stored.bytes)) {
				Some(record) => Some(record),
				None => return_internal_error!(
					"queue {} item {} attempt {} holds an attempt record that does not decode",
					queue.0,
					row.0,
					attempt
				),
			},
		};

		if let Some(record) = record {
			if record.finished_at >= expiry_floor {
				return Ok(None);
			}
			let sweep = if !view_owned {
				Sweep::Purge
			} else if query_txn.get(&[RowKey::new(queue, row).into()])?.pop().flatten().is_some() {
				Sweep::HandOff
			} else {
				Sweep::AttemptsOnly
			};
			return Ok(Some(Doomed {
				row,
				sweep,
			}));
		}

		if query_txn.get(&[RowKey::new(queue, row).into()])?.pop().flatten().is_some() {
			warn!(
				queue = queue.0,
				item = row.0,
				attempt,
				"a terminal queue item has no attempt record; queue expire will not delete it without a finish time"
			);
			return Ok(None);
		}

		Ok(Some(Doomed {
			row,
			sweep: Sweep::StateOnly,
		}))
	}

	fn delete_items(&self, queue: QueueId, view: Option<ViewId>, doomed: &[Doomed]) -> Result<Swept, ValueError> {
		let handed: Vec<&Doomed> = doomed.iter().filter(|item| matches!(item.sweep, Sweep::HandOff)).collect();
		let purge: Vec<&Doomed> =
			doomed.iter().filter(|item| matches!(item.sweep, Sweep::Purge | Sweep::AttemptsOnly)).collect();

		let mut skipped = false;
		if !handed.is_empty() {
			let Some(view) = view else {
				return_internal_error!("a queue with no owning view produced a hand-off item")
			};
			let keys = handed
				.iter()
				.map(|item| TaggedKey::from(RowKey::new(queue, item.row)).encode())
				.collect();
			match hand_off(&self.engine, view, keys, RemoveVisibility::Announced) {
				HandOff::Sent => {}
				HandOff::Skipped => skipped = true,
			}
		}
		if purge.is_empty() {
			return Ok(Swept {
				deleted: 0,
				skipped,
			});
		}

		let mut txn = self.engine.begin_command(IdentityId::system())?;
		let mut attempt_keys = Vec::new();
		for item in &purge {
			let stream = txn.range(QueueAttemptKey::item_scan(queue, item.row), RangeScope::All, 1024)?;
			for entry in stream {
				let entry = entry?;
				let TaggedKey::QueueAttempt(key) = entry.key else {
					return_internal_error!(
						"queue attempt scan yielded a key that is not a QueueAttemptKey"
					)
				};
				attempt_keys.push(key);
			}
		}

		for key in &attempt_keys {
			txn.remove(vec![(key.clone().into(), None)])?;
		}
		for item in purge.iter().filter(|item| matches!(item.sweep, Sweep::Purge)) {
			txn.remove(vec![(RowKey::new(queue, item.row).into(), None)])?;
		}
		txn.commit()?;

		Ok(Swept {
			deleted: purge.len() as u64,
			skipped,
		})
	}

	fn expiry_floor_of(&self, queue: &Queue, now: DateTime) -> Option<(DateTime, (Floor, FloorTerm))> {
		let ttl = queue.done.ttl?;
		let binding = self.plane.cutoff_with_binding(LifecycleClass::QueueDoneTtl, now, Some(ttl))?;
		match binding.0 {
			Floor::Instant(expiry_floor) => Some((expiry_floor, binding)),
			Floor::Version(_) => None,
		}
	}
}

impl<E: LifecycleEngine> LifecycleTask for QueueExpireTask<E> {
	fn name(&self) -> &'static str {
		"queue-expire"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Maintenance
	}

	fn interval(&self) -> Duration {
		self.config.get_config_duration(ConfigKey::QueueExpireInterval)
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[LifecycleClass::QueueDoneTtl]
	}

	#[instrument(name = "queue::expire::slice", level = "debug", skip_all, fields(scanned = Empty, deleted = Empty))]
	fn run_slice(&mut self) -> Progress {
		let now = self.clock.now();
		let budget = (self.config.get_config_uint64(ConfigKey::QueueExpireBatchSize) as usize).max(1);

		let queues = match self.queues() {
			Ok(queues) => queues,
			Err(e) => panic!("queue expire failed to list queues: {}", e),
		};

		let resume = self.item_cursor.take();
		let start = match &resume {
			Some(cursor) => queues.iter().position(|queue| queue.id == cursor.queue).unwrap_or(0),
			None => 0,
		};

		let mut scanned = 0usize;
		let mut deleted = 0u64;
		let mut floor = None;
		let mut parked: Option<ItemCursor> = None;
		let mut backlog = 0u64;
		let mut skipped = 0u64;

		'queues: for queue in &queues[start.min(queues.len())..] {
			let Some((expiry_floor, binding)) = self.expiry_floor_of(queue, now) else {
				continue;
			};
			floor = Some(binding);
			let view = match self.owning_view(queue) {
				Ok(view) => view,
				Err(e) => panic!(
					"queue expire failed to find the view that owns queue {}: {}",
					queue.id.0, e
				),
			};
			let mut queue_skipped = false;

			let resume_here = resume.as_ref().filter(|cursor| cursor.queue == queue.id);
			let partitions = self.partitions(queue.id);
			let first_partition = resume_here
				.and_then(|cursor| {
					partitions.iter().position(|partition| *partition == cursor.partition)
				})
				.unwrap_or(0);

			for partition in partitions[first_partition..].iter().cloned() {
				let mut after = resume_here
					.filter(|cursor| cursor.partition == partition)
					.map(|cursor| cursor.last.clone());

				loop {
					let remaining = budget.saturating_sub(scanned);
					if remaining == 0 {
						if let Some(last) = after {
							parked = Some(ItemCursor {
								queue: queue.id,
								partition,
								last,
							});
						}
						break 'queues;
					}

					let states = match self.scan_states(
						queue.id,
						partition.clone(),
						after.as_ref(),
						remaining,
					) {
						Ok(states) => states,
						Err(e) => panic!(
							"queue expire failed to scan the item states of queue {} partition {:?}: {}",
							queue.id.0, partition, e
						),
					};
					if states.is_empty() {
						break;
					}

					scanned += states.len();
					after = states.last().map(|(key, ..)| key.clone());
					let drained = states.len() < remaining;

					let mut doomed = Vec::new();
					for (_, row, status, attempt) in &states {
						if *status != QueueItemStatus::Done && *status != QueueItemStatus::Dead
						{
							continue;
						}
						match self.classify(
							queue.id,
							view.is_some(),
							*row,
							*attempt,
							expiry_floor,
						) {
							Ok(Some(item)) => doomed.push(item),
							Ok(None) => {}
							Err(e) => panic!(
								"queue expire failed to classify item {} of queue {}: {}",
								row.0, queue.id.0, e
							),
						}
					}

					if !doomed.is_empty() {
						match self.delete_items(queue.id, view, &doomed) {
							Ok(swept) => {
								deleted += swept.deleted;
								queue_skipped |= swept.skipped;
							}
							Err(e) if is_conflict(&e) => {
								backlog += 1;
								doomed.clear();
							}
							Err(e) => panic!(
								"queue expire failed to delete items of queue {}: {}",
								queue.id.0, e
							),
						}

						let rows: Vec<RowNumber> = doomed
							.iter()
							.filter(|item| {
								matches!(item.sweep, Sweep::Purge | Sweep::StateOnly)
							})
							.map(|item| item.row)
							.collect();
						if let Err(e) = remove_item_states(
							&Arc::new(TransactionContext::system(
								self.engine.runtime_context().clone(),
							)),
							&self.engine.single_owned(),
							queue.id,
							partition.clone(),
							&rows,
						) {
							panic!(
								"queue expire failed to remove the item states of queue {} partition {:?}: {}",
								queue.id.0, partition, e
							);
						}
					}

					if drained {
						break;
					}
				}
			}
			skipped += u64::from(queue_skipped);

			if queue.deduplicate.is_some() {
				let remaining = budget.saturating_sub(scanned).max(1);
				match self.sweep_deduplication(queue.id, now, remaining) {
					Ok((removed, drained)) => {
						deleted += removed;
						if !drained {
							backlog += 1;
						}
					}
					Err(e) if is_conflict(&e) => backlog += 1,
					Err(e) => panic!(
						"queue expire failed to sweep deduplication records of queue {}: {}",
						queue.id.0, e
					),
				}
			}
		}

		backlog += u64::from(parked.is_some());
		self.item_cursor = parked;
		let span = Span::current();
		span.record("scanned", scanned);
		span.record("deleted", deleted);

		self.plane.record_reclamation(LifecycleClass::QueueDoneTtl, floor, deleted, backlog + skipped);

		if backlog > 0 {
			debug!(scanned, deleted, "queue expire yielded with a backlog");
			self.plane.record_budget_exhausted(LifecycleClass::QueueDoneTtl);
			Progress::Yielded
		} else {
			Progress::Exhausted
		}
	}
}
