// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{num::NonZeroU64, ops::Bound, slice::from_ref};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		store::{RangePage, RowLimit, WalkStep},
	},
	key::{
		any::TaggedKey,
		operator::{
			keyspace::timer::{
				TimerIndex as TimerIndexSpace, TimerIndexKey, TimerWheel as TimerWheelSpace,
				TimerWheelKey, timer_id,
			},
			state::{GroupId, GroupStateKey, GroupStateRange, KeyspaceId, OperatorStateKey},
		},
		typed::direction::Asc,
	},
	state::{
		timer::{TimerKind, TimerMove},
		typed::{SuffixBytes, typed_key},
	},
};
use reifydb_store_operator::store::OperatorStore;
use reifydb_value::{error::ValueError, reifydb_assertions, value::datetime::DateTime};

use crate::{
	error::FlowAsyncError,
	timer::{Timer, TimerDue},
	transaction::{
		FlowTransaction,
		state::{StateExtension, StateRange, decode_payload, encode_payload},
	},
};

pub const MAX_TIMERS_PER_SCAN: usize = 1_024;

pub struct DueTimers {
	pub timers: Vec<Timer>,
	pub next: Option<DateTime>,
	pub resume: Option<TimerWheelKey>,
}

pub struct TimerWheel;

impl TimerWheel {
	pub fn arm(operator: OperatorId, txn: &mut impl FlowTransaction, timer: &Timer) -> Result<(), ValueError> {
		if !timer.kind.is_unique() {
			txn.state_set(
				operator,
				vec![(
					timer_key(timer.due, timer.kind, &timer.key),
					encode_payload(&timer.key.to_vec())?,
				)],
			)?;
			return Ok(());
		}
		let index = index_key(timer.kind, &timer.key);
		let previous = armed_at(operator, txn, &index)?;
		if previous == Some(timer.due) {
			return Ok(());
		}
		if let Some(previous) = previous {
			let stale = timer_key(previous, timer.kind, &timer.key);
			reifydb_assertions! {
				assert!(
					txn.state_get(operator, from_ref(&stale))?.pop().flatten().is_some(),
					"the timer index names an instant the wheel does not hold, so the two have \
					 diverged and the stale wheel row can never be cancelled again; every arm would \
					 then leave a permanent entry and the due probe degrades with it \
					 (operator={}, previous={:?}, requested={:?})",
					operator.0,
					previous,
					timer.due
				);
			}
			txn.state_remove(operator, from_ref(&stale))?;
		}
		txn.state_set(
			operator,
			vec![(timer_key(timer.due, timer.kind, &timer.key), encode_payload(&timer.key.to_vec())?)],
		)?;
		txn.state_set(operator, vec![(index, encode_payload(&timer.due)?)])?;
		Ok(())
	}

	pub fn armed(
		operator: OperatorId,
		txn: &mut impl FlowTransaction,
		kind: TimerKind,
		key: &EncodedKey,
	) -> Result<Option<DateTime>, ValueError> {
		armed_at(operator, txn, &index_key(kind, key))
	}

	pub fn disarm(operator: OperatorId, txn: &mut impl FlowTransaction, timer: &Timer) -> Result<(), ValueError> {
		if timer.kind.is_unique() {
			let index = index_key(timer.kind, &timer.key);
			if armed_at(operator, txn, &index)? == Some(timer.due) {
				txn.state_remove(operator, from_ref(&index))?;
			}
		}
		txn.state_remove(operator, &[timer_key(timer.due, timer.kind, &timer.key)])?;
		Ok(())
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
				"a unique kind keeps a timer index that a batched rearm never updates, so the index \
				 would name instants the wheel no longer holds (operator={}, kind={})",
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
		let removes: Vec<GroupStateKey> = moving
			.iter()
			.filter_map(|timer| timer.before.map(|due| timer_key(due, kind, &timer.key)))
			.collect();
		let mut sets = Vec::new();
		for timer in &moving {
			if let Some(due) = timer.after {
				sets.push((timer_key(due, kind, &timer.key), encode_payload(&timer.key.to_vec())?));
			}
		}
		if !removes.is_empty() {
			txn.state_remove(operator, &removes)?;
		}
		if !sets.is_empty() {
			txn.state_set(operator, sets)?;
		}
		Ok(())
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
				"a backlog kind holds no timer index, so a disarm addressed by key alone cannot name \
				 which of its instants to cancel and would leave every one of them armed \
				 (operator={}, kind={})",
				operator.0,
				kind as u8
			);
		}
		let index = index_key(kind, key);
		let Some(due) = armed_at(operator, txn, &index)? else {
			return Ok(());
		};
		txn.state_remove(operator, &[timer_key(due, kind, key)])?;
		txn.state_remove(operator, from_ref(&index))?;
		Ok(())
	}

	pub fn next_due_stored(operator: OperatorId, store: &OperatorStore) -> Result<Option<TimerDue>, ValueError> {
		let mut start = Bound::Unbounded;
		loop {
			let wheel = GroupStateRange::Keyspace {
				group: GroupId::ROOT,
				keyspace: KeyspaceId::TIMER_WHEEL,
				start,
				end: Bound::Unbounded,
			};
			let one = RangePage::new(WalkStep::new(NonZeroU64::MIN), RowLimit::new(NonZeroU64::MIN));
			let batch = store.range_batch(wheel.for_operator(operator), one)?;
			if let Some((key, _)) = batch.items.first() {
				let unframed = || FlowAsyncError::StateKeyUnframed {
					operator,
					key: key.as_encoded().clone(),
				};
				let (_, _, suffix) =
					OperatorStateKey::decode_inner(key.as_slice()).ok_or_else(unframed)?;
				let due = TimerWheelKey::from_suffix_bytes(suffix).ok_or_else(unframed)?.due.0;
				return Ok(Some(TimerDue {
					operator_id: operator,
					due,
				}));
			}
			let Some(resume) = batch.resume else {
				return Ok(None);
			};
			let (_, _, suffix) = OperatorStateKey::decode_inner(resume.as_slice()).ok_or_else(|| {
				FlowAsyncError::StateKeyUnframed {
					operator,
					key: resume.as_encoded().clone(),
				}
			})?;
			start = Bound::Excluded(suffix.to_vec());
		}
	}

	pub fn take_due(
		operator: OperatorId,
		txn: &mut impl FlowTransaction,
		flow_watermark: DateTime,
		limit: usize,
		from: Option<&TimerWheelKey>,
	) -> Result<DueTimers, ValueError> {
		if limit == 0 {
			return Ok(DueTimers {
				timers: Vec::new(),
				next: None,
				resume: None,
			});
		}
		let take = limit.min(MAX_TIMERS_PER_SCAN);
		let wheel = GroupStateRange::Keyspace {
			group: GroupId::ROOT,
			keyspace: KeyspaceId::TIMER_WHEEL,
			start: match from.map(|key| key.to_suffix_bytes()) {
				Some(suffix) => Bound::Excluded(suffix),
				None => Bound::Unbounded,
			},
			end: Bound::Unbounded,
		};
		let batch = txn.state_range(
			operator,
			StateRange::forward(wheel, "timer::take_due").limit(take.saturating_add(1)),
		)?;
		let mut due = Vec::new();
		let mut next = None;
		for item in &batch.items {
			let TaggedKey::OperatorState(decoded) = &item.key else {
				panic!("state_range must return OperatorState keys");
			};
			let suffix = TimerWheelKey::from_suffix_bytes(&decoded.suffix)
				.expect("state_range must return timer wheel suffixes");
			let timer = Timer {
				due: suffix.due.0,
				kind: suffix.kind.0,
				key: armed_key(&EncodedPodRow::from(item.bytes.clone()))?,
			};
			if timer.due > flow_watermark || due.len() == take {
				next = Some(timer.due);
				break;
			}
			due.push(timer);
		}

		let unique_indices: Vec<GroupStateKey> = due
			.iter()
			.filter(|timer| timer.kind.is_unique())
			.map(|timer| index_key(timer.kind, &timer.key))
			.collect();
		let armed: Vec<Option<DateTime>> = if unique_indices.is_empty() {
			Vec::new()
		} else {
			txn.state_get(operator, &unique_indices)?
				.iter()
				.map(|row| row.as_ref().map(decode_payload::<DateTime>).transpose())
				.collect::<Result<_, ValueError>>()?
		};
		let mut armed = armed.into_iter();

		let mut doomed = Vec::with_capacity(due.len());
		for timer in &due {
			doomed.push(timer_key(timer.due, timer.kind, &timer.key));
			if timer.kind.is_unique() {
				let named = armed.next().flatten();
				if named == Some(timer.due) {
					doomed.push(index_key(timer.kind, &timer.key));
				}
			}
		}
		txn.state_remove(operator, &doomed)?;

		Ok(DueTimers {
			resume: due.last().map(|timer| wheel_suffix(timer.due, timer.kind, &timer.key)),
			timers: due,
			next,
		})
	}
}

fn wheel_suffix(due: DateTime, kind: TimerKind, key: &EncodedKey) -> TimerWheelKey {
	TimerWheelKey {
		due: Asc(due),
		kind: Asc(kind),
		id: Asc(timer_id(key.as_slice())),
	}
}

fn timer_key(due: DateTime, kind: TimerKind, key: &EncodedKey) -> GroupStateKey {
	typed_key::<TimerWheelSpace>(GroupId::ROOT, &wheel_suffix(due, kind, key))
}

fn index_key(kind: TimerKind, key: &EncodedKey) -> GroupStateKey {
	typed_key::<TimerIndexSpace>(
		GroupId::ROOT,
		&TimerIndexKey {
			kind: Asc(kind),
			id: Asc(timer_id(key.as_slice())),
		},
	)
}

fn armed_key(row: &EncodedPodRow) -> Result<EncodedKey, ValueError> {
	Ok(EncodedKey::new(&decode_payload::<Vec<u8>>(row)?))
}

fn armed_at(
	operator: OperatorId,
	txn: &mut impl FlowTransaction,
	index: &GroupStateKey,
) -> Result<Option<DateTime>, ValueError> {
	match txn.state_get(operator, from_ref(index))?.pop().flatten() {
		Some(row) => Ok(Some(decode_payload::<DateTime>(&row)?)),
		None => Ok(None),
	}
}
