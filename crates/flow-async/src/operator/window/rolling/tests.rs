// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap as TestBTreeMap, HashMap as TestHashMap},
	ops::Bound,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_window::{
	engine::{
		pane::{PaneEvents, PaneGroups},
		publish::RowPublisher,
	},
	state::seal::{coord::Coord, rule::EvictionRule},
};
use reifydb_model::{
	key::operator::{
		keyspace::operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
		state::{GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask},
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, StateStore, TimerKind, TimerStore},
	},
};
use reifydb_store_api::operator::operator_queue::map::OperatorQueue;
use reifydb_testing::per_key;
use reifydb_value::value::{
	datetime::DateTime,
	digest::Digest,
	value_type::{ValueType, scalar::ScalarType},
};

use super::*;
use crate::operator::{
	aggregation::{
		accumulator::WindowSlotKey,
		core::{SlotRow, tests::slot_row},
	},
	state::tests::inner_bytes,
};

const PPM: u32 = 10_000;

type Contribution = (WindowSlotKey, SlotRow);

fn order(millis: i64) -> u64 {
	DateTime::from_millis(millis).to_order()
}

fn evict_instant(oldest: u64, span: Duration) -> DateTime {
	EvictionRule::rolling(span).eviction_instant_from_order(oldest).at()
}

#[test]
fn the_coordinate_one_span_behind_the_operator_watermark_is_due_to_evict_at_that_operator_watermark() {
	let span = Duration::from_seconds(5).expect("representable span");
	let operator_watermark = order(10_000);

	let armed = evict_instant(order(5_000), span);
	assert!(
		armed.to_order() <= operator_watermark,
		"a coordinate exactly one span behind the operator watermark must already be due"
	);
	assert_eq!(
		ByDateTime(armed).saturating_sub_span(span).to_order(),
		order(5_000),
		"and the cutoff that firing derives must land on that coordinate, not past it"
	);
	assert!(
		evict_instant(order(5_001), span).to_order() > operator_watermark,
		"one millisecond newer is still inside the window and must not be armed yet"
	);
}

#[derive(Default)]
struct MockStore {
	state: TestHashMap<Vec<u8>, EncodedPodRow>,
	rows: TestHashMap<(GroupId, Vec<u8>), u64>,
	next_row: u64,
	queues: TestHashMap<KeyspaceId, OperatorQueue>,
}

impl TimerStore for MockStore {
	fn arm_timer(&mut self, _due: DateTime, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
		unreachable!("the window engine never arms timers; only the shell above it does")
	}

	fn disarm_timer(&mut self, _due: DateTime, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
		unreachable!("the window engine never disarms timers; only the shell above it does")
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		Ok(None)
	}
}

impl MockStore {
	fn row_number_for(&mut self, group: GroupId, key: &EncodedKey) -> (RowNumber, bool) {
		let slot = (group, key.as_bytes().to_vec());
		if let Some(&row) = self.rows.get(&slot) {
			return (RowNumber(row), false);
		}
		self.next_row += 1;
		self.rows.insert(slot, self.next_row);
		(RowNumber(self.next_row), true)
	}
}

impl MockStore {
	fn queue(&mut self, queue: KeyspaceId) -> &mut OperatorQueue {
		self.queues.entry(queue).or_insert_with(|| {
			OperatorQueue::new(&OPERATOR_QUEUES[operator_queue_slot(queue).expect("an operator queue id")])
		})
	}
}

impl OperatorQueueAccess for MockStore {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		for (key, row) in rows {
			self.queue(queue).push(key.as_slice(), row);
		}
		Ok(())
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.queue(queue).pop_through(from, through, limit))
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		Ok(self.queue(queue).peek(from, 1).pop())
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.queue(queue).peek(from, limit))
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		for key in keys {
			self.queue(queue).remove(key.as_slice());
		}
		Ok(())
	}
}

impl StateStore for MockStore {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		Ok(keys.iter().map(|key| self.state.get(key.as_slice()).cloned()).collect())
	}
	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		let range = inner_bytes(range);

		let mut entries: Vec<(Vec<u8>, EncodedPodRow)> = self
			.state
			.iter()
			.filter(|(k, _)| {
				let k = k.as_slice();
				let start_ok = match &range.start {
					Bound::Included(s) => k >= s.as_bytes(),
					Bound::Excluded(s) => k > s.as_bytes(),
					Bound::Unbounded => true,
				};
				let end_ok = match &range.end {
					Bound::Included(e) => k <= e.as_bytes(),
					Bound::Excluded(e) => k < e.as_bytes(),
					Bound::Unbounded => true,
				};
				start_ok && end_ok
			})
			.map(|(k, v)| (k.clone(), v.clone()))
			.collect();
		entries.sort_by(|a, b| a.0.cmp(&b.0));
		if let Some(limit) = limit {
			entries.truncate(limit);
		}
		Ok(entries
			.into_iter()
			.map(|(k, v)| {
				let k = GroupStateKey::from_framed(EncodedKey::new(k))
					.expect("fake store holds an unframed state key");
				(k, v)
			})
			.collect())
	}
	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(keys.iter().map(|key| self.row_number_for(group, key)).collect())
	}
	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(groups.iter().map(|group| self.row_number_for(*group, &EncodedKey::new(Vec::new()))).collect())
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		let first = self.next_row + 1;
		self.next_row += count as u64;
		Ok(RowNumber(first))
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(groups.iter().map(|group| self.rows.get(&(*group, Vec::new())).map(|&row| RowNumber(row))).collect())
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		for (group, row) in rows {
			self.rows.insert((*group, Vec::new()), row.0);
		}
		Ok(())
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(keys.iter()
			.map(|key| self.rows.get(&(group, key.as_bytes().to_vec())).map(|&row| RowNumber(row)))
			.collect())
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		for key in keys {
			self.state.remove(key.as_slice());
		}
		Ok(())
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		per_key::read_batch(self, keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		per_key::write_batch(self, batch)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		for (key, payload) in rows {
			self.state.insert(key.as_slice().to_vec(), payload);
		}
		Ok(())
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		per_key::group_sweep(self, groups, limit, keyspaces)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		for key in keys {
			self.rows.remove(&(group, key.as_bytes().to_vec()));
		}
		Ok(())
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		for group in groups {
			self.rows.remove(&(*group, Vec::new()));
		}
		Ok(())
	}

	fn batch_time(&self) -> DateTime {
		DateTime::EPOCH
	}
}

type TimeKey = (u64, u64);

struct Lcg(u64);

impl Lcg {
	fn below(&mut self, bound: u64) -> u64 {
		self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		(self.0 >> 33) % bound
	}

	fn group(&mut self) -> Hash128 {
		Hash128((self.below(4) + 1) as u128)
	}

	fn latency(&mut self) -> Option<f64> {
		match self.below(10) {
			0 => None,
			1 => Some(0.0),
			2 | 3 => Some(-((self.below(1_000_000) + 1) as f64) / 7.0),
			_ => Some(self.below(1_000_000) as f64 / 3.0),
		}
	}
}

fn digest_kind() -> SlotKind {
	SlotKind::Digest {
		accuracy: Some(PPM),
	}
}

fn inputs(kinds: &[SlotKind], latency: Option<f64>) -> SlotRow {
	let value = latency.map(Value::float64).unwrap_or_else(Value::none);
	slot_row(kinds.iter().map(|_| Some(value.clone())).collect())
}

fn assert_frame(kinds: &[SlotKind], output: &[Value], frame: &[Option<f64>], context: &str) {
	let present: Vec<f64> = frame.iter().flatten().copied().collect();
	for (kind, value) in kinds.iter().zip(output) {
		let expected = match kind {
			SlotKind::Digest {
				..
			} => {
				let mut digest = Digest::new(ScalarType::Float64, PPM).unwrap();
				for v in &present {
					digest.add_value(&Value::float64(*v)).unwrap();
				}
				if present.is_empty() {
					Value::none()
				} else {
					Value::Digest(Box::new(digest))
				}
			}
			SlotKind::Min => {
				present.iter().copied().reduce(f64::min).map(Value::float64).unwrap_or_else(Value::none)
			}
			other => panic!("the frame oracle has no answer for {other:?}"),
		};
		assert_eq!(value, &expected, "{kind:?} diverged from a rebuild of the frame at {context}");
	}
}

fn time_frame_of(
	live: &TestBTreeMap<Hash128, TestBTreeMap<TimeKey, Option<f64>>>,
	group: &Hash128,
) -> Vec<Option<f64>> {
	live.get(group).map(|rows| rows.values().copied().collect()).unwrap_or_default()
}

struct Frame {
	live: TestBTreeMap<Hash128, TestBTreeMap<TimeKey, Option<f64>>>,
	newest: TestHashMap<Hash128, u64>,
	drop: u64,
	retract: u64,
}

impl Frame {
	fn admits(&self, group: &Hash128, ms: u64, cutoff: Option<u64>, retraction: bool) -> bool {
		if cutoff.is_some_and(|cutoff| ms <= cutoff) {
			return false;
		}
		let line = if retraction {
			self.retract
		} else {
			self.drop
		};
		self.newest.get(group).is_none_or(|newest| ms >= newest.saturating_sub(line))
	}

	fn forget_empty(&mut self) {
		let empty: Vec<Hash128> =
			self.live.iter().filter(|(_, rows)| rows.is_empty()).map(|(group, _)| *group).collect();
		for group in empty {
			self.live.remove(&group);
			self.newest.remove(&group);
		}
	}
}

fn millis(ms: u64) -> ByDateTime {
	ByDateTime(DateTime::from_millis(i64::try_from(ms).expect("test millis fit in i64")))
}

fn drive_time_frame(kinds: &[SlotKind], immutable_ms: Option<u64>, seed: u64) {
	let drop_ms = 3u64;
	let drop_span = Duration::from_milliseconds(drop_ms as i64).unwrap();
	let retract_ms = immutable_ms.unwrap_or(drop_ms);
	let retract = Duration::from_milliseconds(retract_ms as i64).unwrap();
	let spans = PaneSpans {
		size: Duration::from_seconds(60).unwrap(),
		lag: Duration::zero(),
		drop: drop_span,
		retract,
	};
	let mut engine = if rolling_runs_on_running_total(kinds) {
		NativePaneEngine::running(spans)
	} else {
		NativePaneEngine::queue(spans, Merge::of())
	};
	let mut store = MockStore::default();
	let new_accumulator = || RowAccumulator::new(kinds, None);
	let mut rng = Lcg(seed);
	let mut frame = Frame {
		live: TestBTreeMap::new(),
		newest: TestHashMap::new(),
		drop: drop_ms,
		retract: retract_ms,
	};
	let mut evicted: Vec<(Hash128, TimeKey, Option<f64>)> = Vec::new();
	let mut cutoff: Option<u64> = None;
	let (mut base, mut seq, mut checked, mut shared_slots, mut evictions, mut dropped) =
		(1_000u64, 0u64, 0usize, 0usize, 0usize, 0u64);

	for round in 0..300u64 {
		let mut plan: Vec<(Hash128, TimeKey, Option<f64>, bool)> = Vec::new();
		if round % 3 == 2 {
			let held: Vec<(Hash128, TimeKey, Option<f64>)> = frame
				.live
				.iter()
				.flat_map(|(g, rows)| rows.iter().map(move |(k, v)| (*g, *k, *v)))
				.collect();
			for _ in 0..=rng.below(2) {
				if held.is_empty() {
					break;
				}
				let (group, key, value) = held[rng.below(held.len() as u64) as usize];
				if !plan.iter().any(|(g, k, _, _)| *g == group && *k == key) {
					plan.push((group, key, value, false));
				}
			}
		}
		if round % 7 == 6 && !evicted.is_empty() {
			let (group, key, value) = evicted.swap_remove(rng.below(evicted.len() as u64) as usize);
			plan.push((group, key, value, false));
		}
		for _ in 0..=rng.below(4) {
			seq += 1;
			let group = rng.group();
			let key = (base + rng.below(6), seq);
			plan.push((group, key, rng.latency(), true));
		}

		let mut groups: PaneGroups<Hash128, ByDateTime, Contribution> = TestBTreeMap::new();
		let mut admitted: Vec<(Hash128, TimeKey, Option<f64>, bool)> = Vec::new();
		let mut round_dropped = 0u64;
		for (group, (ms, seq), value, is_add) in &plan {
			let contribution = (WindowSlotKey::new(millis(*ms), *seq), inputs(kinds, *value));
			let events = &mut groups
				.entry(*group)
				.or_insert_with(|| (GroupId::hashed(*group), PaneEvents::default()))
				.1;
			if *is_add {
				events.insert(millis(*ms), *seq, contribution);
			} else {
				events.remove(millis(*ms), *seq, contribution);
			}
			if frame.admits(group, *ms, cutoff, !*is_add) {
				admitted.push((*group, (*ms, *seq), *value, *is_add));
			} else {
				round_dropped += 1;
			}
		}
		for (group, key, value, is_add) in admitted {
			let rows = frame.live.entry(group).or_default();
			if is_add {
				if rows.keys().any(|(ms, _)| *ms == key.0) {
					shared_slots += 1;
				}
				rows.insert(key, value);
			} else {
				rows.remove(&key);
			}
			let newest = frame.newest.entry(group).or_insert(key.0);
			*newest = (*newest).max(key.0);
		}
		frame.forget_empty();

		let order: Vec<_> = groups.keys().cloned().collect();
		let applied = engine
			.apply(
				&mut store,
				groups,
				&order,
				cutoff.map(millis),
				&new_accumulator,
				&RowPublisher {
					key: Some(&|_: &Hash128| Ok(Vec::<Value>::new())),
					finalize: &finalize_rolling,
					on_empty: OnEmpty::Remove,
					empty: &|_| Ok(None),
				},
			)
			.unwrap();
		dropped += round_dropped;
		assert_eq!(
			applied.sealed_drops + applied.immutable_drops,
			round_dropped,
			"the engine dropped a different number of late rows than the seal and retract lines allow at round {round}"
		);
		for emit in &applied.emits {
			let rows = time_frame_of(&frame.live, &emit.group);
			match &emit.post {
				None => assert!(
					rows.is_empty(),
					"a group with rows in its frame was withdrawn at apply round {round}"
				),
				Some(post) => {
					assert_frame(kinds, &post.last_value, &rows, &format!("apply round {round}"))
				}
			}
			checked += 1;
		}

		if round % 5 == 4 {
			let next = base.saturating_sub(20);
			cutoff = Some(next);
			let aged_out = engine
				.age_out_due(
					&mut store,
					millis(next),
					&RowPublisher::<_, Vec<Value>, _, _, _> {
						key: None,
						finalize: &finalize_rolling,
						on_empty: OnEmpty::Remove,
						empty: &|_| Ok(None),
					},
				)
				.unwrap();
			for (group, rows) in frame.live.iter_mut() {
				let kept = rows.split_off(&(next + 1, 0));
				evictions += rows.len();
				evicted.extend(rows.iter().map(|(key, value)| (*group, *key, *value)));
				*rows = kept;
			}
			frame.forget_empty();
			for aged in &aged_out {
				let rows = time_frame_of(&frame.live, &aged.group);
				match &aged.post {
					None => assert!(
						rows.is_empty(),
						"a group with rows in its frame aged out at round {round}"
					),
					Some(post) => assert_frame(
						kinds,
						&post.last_value,
						&rows,
						&format!("age out round {round}"),
					),
				}
				checked += 1;
			}
		}
		base += rng.below(4) + 1;
	}

	let drained = engine
		.age_out_due(
			&mut store,
			millis(base + 1_000_000),
			&RowPublisher::<_, Vec<Value>, _, _, _> {
				key: None,
				finalize: &finalize_rolling,
				on_empty: OnEmpty::Remove,
				empty: &|_| Ok(None),
			},
		)
		.unwrap();
	assert!(drained.iter().all(|emit| emit.post.is_none()), "draining past every slot must withdraw every group");
	assert!(checked > 500, "the churn must check the frame often, checked {checked}");
	assert!(
		shared_slots > 50,
		"rows must share a slot, or a per-slot answer cannot differ from the frame, shared {shared_slots}"
	);
	assert!(
		evictions > 200,
		"slots must leave the frame, or a pane is never subtracted or popped, evicted {evictions}"
	);
	assert!(dropped > 20, "late rows must reach the seal and retract lines, dropped {dropped}");
}

#[test]
fn a_digest_slot_takes_the_running_path_unless_a_min_or_max_sends_it_to_the_queue() {
	let cases = [
		(vec![digest_kind()], true),
		(vec![SlotKind::Min, digest_kind()], false),
		(vec![digest_kind(), SlotKind::Max], false),
	];
	for (kinds, running) in cases {
		assert_eq!(rolling_runs_on_running_total(&kinds), running, "{kinds:?} picks the wrong rolling fold");
	}
}

#[test]
fn a_running_digest_equals_a_digest_rebuilt_from_the_time_frame_across_seeded_add_evict_churn() {
	let kinds = [digest_kind()];
	assert!(rolling_runs_on_running_total(&kinds), "a lone digest slot must take the running path");
	drive_time_frame(&kinds, None, 0xD16E_5744_0001);
}

#[test]
fn a_digest_next_to_a_min_on_the_queue_equals_a_rebuild_of_the_time_frame() {
	let kinds = [SlotKind::Min, digest_kind()];
	assert!(!rolling_runs_on_running_total(&kinds), "a min beside a digest must take the queue");
	for immutable in [None, Some(15)] {
		drive_time_frame(&kinds, immutable, 0xD16E_5744_0002);
	}
}

#[test]
fn a_zero_row_is_count_zero_typed_sum_zero_kept_last_time_and_none_for_the_rest() {
	let at = DateTime::from_millis(42_000);
	let kinds = [
		SlotKind::Count {
			count_star: true,
		},
		SlotKind::Sum,
		SlotKind::Sum,
		SlotKind::WindowLast,
		SlotKind::Min,
		SlotKind::Avg,
		SlotKind::Last,
	];
	let types = [None, Some(ValueType::Float64), None, None, None, None, None];
	let prior = vec![
		Value::Int64(3),
		Value::float64(2.5),
		Value::Int32(9),
		Value::DateTime(at),
		Value::Int32(1),
		Value::float64(4.0),
		Value::Int32(7),
	];
	let zero = zero_rolling(&kinds, &types, &prior).unwrap().expect("a non-zero row must change");
	assert_eq!(
		zero,
		vec![
			Value::Int64(0),
			Value::float64(0.0),
			Value::Int32(0),
			Value::DateTime(at),
			Value::none(),
			Value::none(),
			Value::none(),
		]
	);
	assert_eq!(zero_rolling(&kinds, &types, &zero).unwrap(), None, "a zero row must not zero again");
}

#[test]
fn a_sum_with_no_type_to_zero_fails_loud() {
	let err = zero_rolling(&[SlotKind::Sum], &[None], &[Value::none()]).unwrap_err();
	assert!(err.to_string().contains("has no zero"), "{err}");
}

#[test]
fn a_rolling_group_published_without_its_group_values_fails_loud() {
	let err = group_key(&HashMap::new(), &Hash128(7)).unwrap_err();
	assert!(err.to_string().contains("without its group values"), "{err}");
}
