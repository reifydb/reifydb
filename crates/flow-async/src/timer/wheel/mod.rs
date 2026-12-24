// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::timer::{TimerWheel as TimerWheelQueue, TimerWheelKey, timer_id},
			state::KeyspaceId,
		},
		typed::direction::{Asc, TailBytes},
	},
	state::{
		operator_queue::DueOperatorQueue,
		timer::{TimerKind, TimerMove, split_member_timer_key},
		typed::SuffixBytes,
	},
};
use reifydb_value::{error::ValueError, reifydb_assertions, value::datetime::DateTime};

use crate::{
	timer::timers_per_scan::TimersPerScan,
	transaction::{
		FlowTransaction,
		operator_queue::{OperatorQueueExtension, TxnOperatorQueue},
	},
};

pub struct TimerWheel;

impl TimerWheel {
	pub fn arm(operator: OperatorId, txn: &mut impl FlowTransaction, timer: &Timer) -> Result<(), ValueError> {
		if timer.kind.is_unique() {
			let previous =
				txn.operator_queue_unique_due(operator, timer.kind, &timer_id(timer.key.as_slice()));
			if previous == Some(timer.due) {
				return Ok(());
			}
			if let Some(previous) = previous {
				DueOperatorQueue::<TimerWheelQueue>::remove(
					&mut queue(txn, operator),
					&[TimerWheelKey {
						due: Asc(previous),
						kind: Asc(timer.kind),
						key: Asc(TailBytes::new(timer.key.as_slice().to_vec())),
					}],
				)?;
			}
		}
		DueOperatorQueue::<TimerWheelQueue>::arm(
			&mut queue(txn, operator),
			vec![(
				TimerWheelKey {
					due: Asc(timer.due),
					kind: Asc(timer.kind),
					key: Asc(TailBytes::new(timer.key.as_slice().to_vec())),
				},
				EncodedPodRow::new(&[]),
			)],
		)
	}

	pub fn armed(
		operator: OperatorId,
		txn: &mut impl FlowTransaction,
		kind: TimerKind,
		key: &EncodedKey,
	) -> Result<Option<DateTime>, ValueError> {
		Ok(txn.operator_queue_unique_due(operator, kind, &timer_id(key.as_slice())))
	}

	pub fn earliest(operator: OperatorId, txn: &mut impl FlowTransaction) -> Result<Option<DateTime>, ValueError> {
		Ok(DueOperatorQueue::<TimerWheelQueue>::earliest(&mut queue(txn, operator))?.map(|key| key.due.0))
	}

	pub fn pop_due(
		operator: OperatorId,
		txn: &mut impl FlowTransaction,
		flow_watermark: DateTime,
		limit: usize,
	) -> Result<Vec<Timer>, ValueError> {
		let limit = limit.min(TimersPerScan::MAX.timers());
		if limit == 0 {
			return Ok(Vec::new());
		}
		Ok(DueOperatorQueue::<TimerWheelQueue>::pop_due(&mut queue(txn, operator), &flow_watermark, limit)?
			.into_iter()
			.map(|(key, _)| Timer {
				due: key.due.0,
				kind: key.kind.0,
				key: EncodedKey::new(key.key.0.as_bytes()),
			})
			.collect())
	}

	pub fn disarm(operator: OperatorId, txn: &mut impl FlowTransaction, timer: &Timer) -> Result<(), ValueError> {
		DueOperatorQueue::<TimerWheelQueue>::remove(
			&mut queue(txn, operator),
			&[TimerWheelKey {
				due: Asc(timer.due),
				kind: Asc(timer.kind),
				key: Asc(TailBytes::new(timer.key.as_slice().to_vec())),
			}],
		)
	}

	pub fn rearm(
		operator: OperatorId,
		txn: &mut impl FlowTransaction,
		kind: TimerKind,
		moves: &[TimerMove],
	) -> Result<(), ValueError> {
		let moving: Vec<&TimerMove> = moves.iter().filter(|timer| timer.before != timer.after).collect();
		reifydb_assertions! {
			assert!(
				!kind.is_unique(),
				"a unique kind keeps a unique map entry that a batched rearm never checks, so one key \
				 could end up with two wheel entries (operator={}, kind={})",
				operator.0,
				kind as u8
			);
			let mut seen: std::collections::HashMap<&[u8], usize> = std::collections::HashMap::new();
			for timer in &moving {
				*seen.entry(timer.key.as_bytes()).or_default() += 1;
			}
			assert!(
				moving.iter().all(|timer| timer.before.is_none() || seen[timer.key.as_bytes()] == 1),
				"a key disarmed in a batched rearm must not move twice in it, otherwise its removal runs \
				 after the other arm and cancels a live timer (operator={})",
				operator.0
			);
		}
		let removes: Vec<TimerWheelKey> = moving
			.iter()
			.filter_map(|timer| {
				timer.before.map(|due| TimerWheelKey {
					due: Asc(due),
					kind: Asc(kind),
					key: Asc(TailBytes::new(timer.key.as_slice().to_vec())),
				})
			})
			.collect();
		let mut sets = Vec::new();
		for timer in &moving {
			if let Some(due) = timer.after {
				sets.push((
					TimerWheelKey {
						due: Asc(due),
						kind: Asc(kind),
						key: Asc(TailBytes::new(timer.key.as_slice().to_vec())),
					},
					EncodedPodRow::new(&[]),
				));
			}
		}
		DueOperatorQueue::<TimerWheelQueue>::remove(&mut queue(txn, operator), &removes)?;
		DueOperatorQueue::<TimerWheelQueue>::arm(&mut queue(txn, operator), sets)
	}

	pub fn disarm_by_key(
		operator: OperatorId,
		txn: &mut impl FlowTransaction,
		kind: TimerKind,
		key: &EncodedKey,
	) -> Result<(), ValueError> {
		reifydb_assertions! {
			assert!(
				kind.is_unique(),
				"a backlog kind holds no unique map entry, so a disarm addressed by key alone cannot name \
				 which of its instants to cancel and would leave every one of them armed \
				 (operator={}, kind={})",
				operator.0,
				kind as u8
			);
		}
		let Some(due) = txn.operator_queue_unique_due(operator, kind, &timer_id(key.as_slice())) else {
			return Ok(());
		};
		DueOperatorQueue::<TimerWheelQueue>::remove(
			&mut queue(txn, operator),
			&[TimerWheelKey {
				due: Asc(due),
				kind: Asc(kind),
				key: Asc(TailBytes::new(key.as_slice().to_vec())),
			}],
		)
	}

	pub fn earliest_due_by_member(
		operator: OperatorId,
		txn: &mut impl FlowTransaction,
		through: DateTime,
		members: usize,
	) -> Result<Vec<Option<DateTime>>, ValueError> {
		let mut earliest: Vec<Option<DateTime>> = vec![None; members];
		txn.operator_queue_walk(operator, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &mut |key, _| {
			let wheel = TimerWheelKey::from_suffix_bytes(key.as_slice())
				.unwrap_or_else(|| panic!("timer wheel key of {} bytes does not decode", key.len()));
			let due = wheel.due.0;
			if due > through {
				return false;
			}
			let slot = split_member_timer_key(wheel.key.0.as_bytes())
				.and_then(|(member, _)| earliest.get_mut(usize::from(member)));
			if let Some(slot) = slot
				&& slot.is_none()
			{
				*slot = Some(due);
			}
			earliest.iter().any(Option::is_none)
		});
		Ok(earliest)
	}
}

fn queue<T: FlowTransaction>(txn: &mut T, operator: OperatorId) -> TxnOperatorQueue<'_, T> {
	TxnOperatorQueue {
		txn,
		operator,
	}
}

#[cfg(test)]
mod tests;
