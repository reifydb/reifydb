// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::Arc};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{pod::EncodedPodRow, queue_attempt::EncodedQueueAttemptRow},
};
use reifydb_core::retry::is_conflict;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		id::buffer::QueueId,
		queue::{
			AttemptOutcome, Queue, QueueAttemptRecord, QueueFailure, QueueItemState, QueueItemStatus,
			decode_queue_attempt, decode_queue_item_state, encode_queue_attempt, on_failure,
		},
	},
	key::queue::{QueueAttemptKey, QueueItemStateKey},
	lifecycle::{
		class::LifecycleClass,
		progress::Progress,
		task::{LifecycleLane, LifecycleTask},
	},
	return_internal_error,
};
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_transaction_api::{
	change::QueueAckTransition,
	queue::scheduling::{ExpiredLease, apply_timeout_transitions, counters::queue_partition_counters},
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	value::{
		datetime::DateTime, duration::Duration, identity::IdentityId, partition::Partition,
		row_number::RowNumber,
	},
};
use tracing::{Span, debug, field::Empty, instrument};

use crate::{engine::LifecycleEngine, plane::LifecyclePlane};

fn releases_work(queue: &Queue, transition: &QueueAckTransition, now: DateTime) -> bool {
	match transition {
		QueueAckTransition::Retry {
			backoff_until,
		} => *backoff_until <= now,
		QueueAckTransition::Done | QueueAckTransition::Dead => queue.ordered_by().is_some(),
	}
}

struct TimeoutCursor {
	queue: QueueId,
	partition: Partition,
	last: EncodedKey,
}

struct Candidate {
	key: EncodedKey,
	row: RowNumber,
	state: QueueItemState,
}

pub struct QueueLeaseTimeoutTask<E: LifecycleEngine = StandardEngine> {
	engine: E,
	plane: LifecyclePlane,
	clock: Clock,
	config: Arc<dyn GetConfig>,
	cursor: Option<TimeoutCursor>,
}

impl<E: LifecycleEngine> QueueLeaseTimeoutTask<E> {
	pub fn new(engine: E, plane: LifecyclePlane, clock: Clock, config: Arc<dyn GetConfig>) -> Self {
		Self {
			engine,
			plane,
			clock,
			config,
			cursor: None,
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
			Err(e) => {
				panic!("queue lease timeout failed to list the partitions of queue {}: {}", queue.0, e)
			}
		}
	}

	fn scan(
		&self,
		queue: QueueId,
		partition: Partition,
		after: Option<&EncodedKey>,
		limit: usize,
	) -> Result<Vec<Candidate>, ValueError> {
		let mut range = QueueItemStateKey::partition_scan(queue, &partition).encode();
		if let Some(after) = after {
			range.start = Bound::Excluded(after.clone());
		}

		let batch = self.engine.single_range(range, limit as u64)?;

		let mut candidates = Vec::with_capacity(batch.items.len());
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
			candidates.push(Candidate {
				key: item.key.clone(),
				row: key.row,
				state,
			});
		}
		Ok(candidates)
	}

	fn attempt_record(
		&self,
		queue: QueueId,
		row: RowNumber,
		attempt: u32,
	) -> Result<Option<QueueAttemptRecord>, ValueError> {
		let mut query_txn = self.engine.begin_query(IdentityId::system())?;
		Ok(query_txn
			.get(&[QueueAttemptKey::new(queue, row, attempt).into()])?
			.pop()
			.flatten()
			.and_then(|stored| decode_queue_attempt(EncodedQueueAttemptRow::view(&stored.bytes))))
	}

	fn write_lost_attempt(
		&self,
		queue: QueueId,
		row: RowNumber,
		attempt: u32,
		now: DateTime,
	) -> Result<(), ValueError> {
		let mut txn = self.engine.begin_command(IdentityId::system())?;
		let key = QueueAttemptKey::new(queue, row, attempt);
		if txn.get(&[key.clone().into()])?.pop().flatten().is_some() {
			return Ok(());
		}

		txn.set(vec![(
			key.clone().into(),
			encode_queue_attempt(&QueueAttemptRecord {
				worker: String::new(),
				outcome: AttemptOutcome::Err,
				response: None,
				finished_at: now,
				lost: true,
				anomaly: None,
			})
			.into(),
		)])?;
		txn.commit()?;

		Ok(())
	}

	fn failure_transition(&self, queue: &Queue, state: &QueueItemState, now: DateTime) -> QueueAckTransition {
		match on_failure(&queue.retry, state, now) {
			QueueFailure::Dead => QueueAckTransition::Dead,
			QueueFailure::Retry {
				backoff_until,
			} => QueueAckTransition::Retry {
				backoff_until,
			},
		}
	}

	fn decide(
		&self,
		queue: &Queue,
		candidate: &Candidate,
		now: DateTime,
	) -> Result<QueueAckTransition, ValueError> {
		let attempt = candidate.state.attempt;
		let Some(record) = self.attempt_record(queue.id, candidate.row, attempt)? else {
			self.write_lost_attempt(queue.id, candidate.row, attempt, now)?;
			return Ok(self.failure_transition(queue, &candidate.state, now));
		};

		if record.lost {
			return Ok(self.failure_transition(queue, &candidate.state, now));
		}

		Ok(match record.outcome {
			AttemptOutcome::Ok => QueueAckTransition::Done,
			AttemptOutcome::Err => self.failure_transition(queue, &candidate.state, now),
			AttemptOutcome::Dead => QueueAckTransition::Dead,
		})
	}

	#[instrument(
		name = "queue::lease_timeout::batch",
		level = "trace",
		skip_all,
		fields(queue = queue.id.0, partition = ?partition, candidates = candidates.len())
	)]
	fn time_out(
		&self,
		queue: &Queue,
		partition: Partition,
		candidates: &[Candidate],
		now: DateTime,
	) -> Result<u64, ValueError> {
		let mut timeouts = Vec::new();
		for candidate in candidates {
			let Some(lease_deadline) = candidate.state.lease_deadline else {
				continue;
			};
			if !Self::is_expired(&candidate.state, now) {
				continue;
			}
			match self.decide(queue, candidate, now) {
				Ok(transition) => timeouts.push((
					ExpiredLease {
						row: candidate.row,
						attempt: candidate.state.attempt,
						key_hash: queue
							.ordered_by()
							.is_some()
							.then_some(candidate.state.key_hash),
						lease_deadline,
					},
					transition,
				)),
				Err(e) if is_conflict(&e) => {}
				Err(e) => panic!(
					"queue lease timeout failed to transition an expired lease of queue {} partition {:?} item {}: {}",
					queue.id.0, partition, candidate.row.0, e
				),
			}
		}

		let applied = apply_timeout_transitions(
			&Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			&self.engine.single_owned(),
			queue.id,
			partition,
			&timeouts,
			now,
		)?;

		let mut timed_out = 0;
		for ((_, transition), applied) in timeouts.iter().zip(applied) {
			if applied {
				timed_out += 1;
				if releases_work(queue, transition, now) {
					self.engine.queue_wake().nudge(queue.id, 1);
				}
			}
		}
		Ok(timed_out)
	}

	fn is_expired(state: &QueueItemState, now: DateTime) -> bool {
		state.status == QueueItemStatus::Leased && state.lease_deadline.is_some_and(|deadline| deadline <= now)
	}
}

impl<E: LifecycleEngine> LifecycleTask for QueueLeaseTimeoutTask<E> {
	fn name(&self) -> &'static str {
		"queue-lease-timeout"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Maintenance
	}

	fn interval(&self) -> Duration {
		self.config.get_config_duration(ConfigKey::QueueLeaseTimeoutInterval)
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[LifecycleClass::QueueLeaseTimeout]
	}

	#[instrument(name = "queue::lease_timeout::slice", level = "debug", skip_all, fields(scanned = Empty, timed_out = Empty))]
	fn run_slice(&mut self) -> Progress {
		let now = self.clock.now();
		let budget = (self.config.get_config_uint64(ConfigKey::QueueLeaseTimeoutBatchSize) as usize).max(1);

		let queues = match self.queues() {
			Ok(queues) => queues,
			Err(e) => panic!("queue lease timeout failed to list queues: {}", e),
		};

		let resume = self.cursor.take();
		let start = match &resume {
			Some(cursor) => queues.iter().position(|queue| queue.id == cursor.queue).unwrap_or(0),
			None => 0,
		};

		let mut scanned = 0usize;
		let mut timed_out = 0u64;
		let mut parked: Option<TimeoutCursor> = None;

		'queues: for queue in &queues[start.min(queues.len())..] {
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
							parked = Some(TimeoutCursor {
								queue: queue.id,
								partition,
								last,
							});
						}
						break 'queues;
					}

					let candidates =
						match self.scan(queue.id, partition.clone(), after.as_ref(), remaining)
						{
							Ok(candidates) => candidates,
							Err(e) => panic!(
								"queue lease timeout failed to scan item state of queue {} partition {:?}: {}",
								queue.id.0, partition, e
							),
						};
					if candidates.is_empty() {
						break;
					}

					scanned += candidates.len();
					after = candidates.last().map(|candidate| candidate.key.clone());
					let drained = candidates.len() < remaining;

					timed_out += match self.time_out(queue, partition.clone(), &candidates, now) {
						Ok(timed_out) => timed_out,
						Err(e) => panic!(
							"queue lease timeout failed to transition the expired leases of queue {} partition {:?}: {}",
							queue.id.0, partition, e
						),
					};

					if drained {
						break;
					}
				}
			}
		}

		let span = Span::current();
		span.record("scanned", scanned);
		span.record("timed_out", timed_out);

		let backlog = u64::from(parked.is_some());
		self.cursor = parked;
		self.plane.record_reclamation(LifecycleClass::QueueLeaseTimeout, None, timed_out, backlog);

		if self.cursor.is_some() {
			debug!(scanned, timed_out, "queue lease timeout yielded with a backlog");
			self.plane.record_budget_exhausted(LifecycleClass::QueueLeaseTimeout);
			Progress::Yielded
		} else {
			Progress::Exhausted
		}
	}
}
