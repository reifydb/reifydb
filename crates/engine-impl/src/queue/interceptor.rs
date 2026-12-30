// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_engine_api::queue::wake::QueueWakeRegistry;
use reifydb_model::{common::CommitVersion, interface::catalog::id::buffer::QueueId};
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_transaction_api::{
	change::{QueueAckTransition, QueueRowAck, RowChange},
	interceptor::transaction::{PostCommitContext, PostCommitInterceptor},
	queue::scheduling::{QueueAdmission, admit_ready_items, apply_ack_transitions},
	single::SingleTransaction,
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition},
};
use tracing::instrument;

pub struct QueueSchedulingInterceptor {
	ctx: Arc<TransactionContext>,
	single: SingleTransaction,
	wake: QueueWakeRegistry,
	clock: Clock,
}

struct ScheduledWork {
	admissions: BTreeMap<(QueueId, Partition), Vec<QueueAdmission>>,
	acks: BTreeMap<(QueueId, Partition), Vec<QueueRowAck>>,
}

impl ScheduledWork {
	fn from_changes(row_changes: &[RowChange]) -> Self {
		let mut admissions: BTreeMap<(QueueId, Partition), Vec<QueueAdmission>> = BTreeMap::new();
		let mut acks: BTreeMap<(QueueId, Partition), Vec<QueueRowAck>> = BTreeMap::new();
		for change in row_changes {
			match change {
				RowChange::QueueInsert(insertion) => {
					admissions
						.entry((insertion.queue_id, insertion.partition.clone()))
						.or_default()
						.push(QueueAdmission {
							row: insertion.row_number,
							key_hash: insertion.key_hash,
							not_before: insertion.not_before,
						});
				}
				RowChange::QueueAck(ack) => {
					acks.entry((ack.queue_id, ack.partition.clone()))
						.or_default()
						.push(ack.clone());
				}
				RowChange::TableInsert(_) => {}
				RowChange::EventTime(_) => {}
			}
		}
		Self {
			admissions,
			acks,
		}
	}
}

impl QueueSchedulingInterceptor {
	pub fn new(
		ctx: Arc<TransactionContext>,
		single: SingleTransaction,
		wake: QueueWakeRegistry,
		clock: Clock,
	) -> Self {
		Self {
			ctx,
			single,
			wake,
			clock,
		}
	}

	#[instrument(
		name = "queue::interceptor::enqueue",
		level = "debug",
		skip_all,
		fields(queue = queue.0, partition = ?partition, items = items.len())
	)]
	fn admit(&self, queue: QueueId, partition: Partition, items: &[QueueAdmission]) -> Result<(), ValueError> {
		admit_ready_items(&self.ctx, &self.single, queue, partition, items)?;
		let now = self.clock.now();
		self.wake.nudge(queue, items.iter().filter(|item| is_due(item.not_before, now)).count());
		Ok(())
	}

	#[instrument(
		name = "queue::interceptor::ack",
		level = "debug",
		skip_all,
		fields(queue = queue.0, partition = ?partition, items = items.len())
	)]
	fn ack(&self, queue: QueueId, partition: Partition, items: &[QueueRowAck]) -> Result<(), ValueError> {
		apply_ack_transitions(&self.ctx, &self.single, queue, partition, items)?;
		let now = self.clock.now();
		self.wake.nudge(queue, items.iter().filter(|ack| releases_work(ack, now)).count());
		Ok(())
	}

	fn admit_committed(&self, target: (QueueId, Partition), items: &[QueueAdmission], version: CommitVersion) {
		let (queue, partition) = target;
		if let Err(err) = self.admit(queue, partition.clone(), items) {
			panic!(
				"queue admit failed after commit: queue {} partition {:?} version {}: {}",
				queue.0, partition, version.0, err
			);
		}
	}

	fn ack_committed(&self, target: (QueueId, Partition), items: &[QueueRowAck], version: CommitVersion) {
		let (queue, partition) = target;
		if let Err(err) = self.ack(queue, partition.clone(), items) {
			panic!(
				"queue ack failed after commit: queue {} partition {:?} version {}: {}",
				queue.0, partition, version.0, err
			);
		}
	}
}

fn is_due(not_before: Option<DateTime>, now: DateTime) -> bool {
	not_before.is_none_or(|instant| instant <= now)
}

fn releases_work(ack: &QueueRowAck, now: DateTime) -> bool {
	match &ack.transition {
		QueueAckTransition::Retry {
			backoff_until,
		} => *backoff_until <= now,
		QueueAckTransition::Done | QueueAckTransition::Dead => ack.key_hash.is_some(),
	}
}

impl PostCommitInterceptor for QueueSchedulingInterceptor {
	fn intercept(&self, ctx: &mut PostCommitContext) -> Result<(), ValueError> {
		if ctx.version == CommitVersion(0) {
			return Ok(());
		}

		for change in &ctx.changes.queue {
			if let (Some(queue), None) = (&change.pre, &change.post) {
				self.wake.wake_all(queue.id);
			}
		}

		if ctx.row_changes.is_empty() {
			return Ok(());
		}

		let work = ScheduledWork::from_changes(&ctx.row_changes);

		for (target, items) in work.admissions {
			self.admit_committed(target, &items, ctx.version);
		}

		for (target, items) in work.acks {
			self.ack_committed(target, &items, ctx.version);
		}

		Ok(())
	}
}
