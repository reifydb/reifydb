// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc};

use reifydb_codec::row::operator::state::{OperatorState, decode, encode};
use reifydb_flow_window::{
	accumulator::{
		AccumulatorEvents, AccumulatorOp, Applied, Contribution as EventOf, Contributions, CountedAccumulator,
		WindowAccumulator, one,
	},
	span::WindowSpan,
	state::seal::coord::Coord,
};
use reifydb_value::value::{
	constraint::{precision::Precision, scale::Scale},
	datetime::DateTime,
	decimal::Decimal,
	number::safe::div::SafeDiv,
	value_type::ValueType,
};

use super::*;
use crate::operator::aggregation::{
	accumulator::numeric::{avg_type, finalize_compensated, sum_type},
	core::{
		SlotColumn, SlotColumns,
		tests::{slot_column, slot_row},
	},
};

const PPM: u32 = 10_000;

const DECIMAL_5_2: ValueType = ValueType::Decimal {
	precision: Precision::new(5),
	scale: Scale::new(2),
};

enum Op<Contribution> {
	Add(Contribution),
	Remove(Contribution),
}

fn drive<A: WindowAccumulator>(accumulator: &mut A, ops: &[Op<EventOf<A>>]) {
	for op in ops {
		match op {
			Op::Add(c) => accumulator.add(one::<A::Contributions>(c.clone()).slice()),
			Op::Remove(c) => accumulator.remove(one::<A::Contributions>(c.clone()).slice()),
		}
	}
}

fn accumulator_events<X: Contributions>(
	ops: impl IntoIterator<Item = (AccumulatorOp, X::Item)>,
) -> AccumulatorEvents<X> {
	let mut events = AccumulatorEvents::new();
	for (op, contribution) in ops {
		events.push(op, contribution);
	}
	events
}

fn i4(v: i32) -> Option<Value> {
	Some(Value::Int32(v))
}

#[test]
fn a_window_slot_key_encodes_to_the_same_bytes_as_the_raw_datetime_layout_it_replaced() {
	#[operator_state]
	struct RawDateTimeSlotKey {
		timestamp: DateTime,
		seq: u64,
	}
	let at = DateTime::from_nanos(1_700_000_000_123_456_789);

	let current = encode(&WindowSlotKey::new(ByDateTime(at), 7)).expect("encode");
	let raw = encode(&RawDateTimeSlotKey {
		timestamp: at,
		seq: 7,
	})
	.expect("encode");

	assert_eq!(current.body(), raw.body(), "the coord field changed the persisted slot layout");
}

#[test]
fn window_slot_key_order_key_survives_storage_and_ignores_seq() {
	let key = WindowSlotKey {
		coord: ByDateTime(DateTime::from_nanos(1_700_000_000_123_456_789)),
		seq: 7,
	};
	let bytes = key.encode_state().unwrap();
	let restored = decode::<WindowSlotKey>(&bytes).unwrap();

	assert_eq!(restored.order_key(), key.order_key());
	assert_eq!(
		restored.order_key().to_order(),
		key.coord.to_order(),
		"the order key is the stored layout, so sub-millisecond detail must survive it"
	);

	let same_millis_other_seq = WindowSlotKey {
		coord: key.coord,
		seq: 99,
	};
	let other_bytes = same_millis_other_seq.encode_state().unwrap();
	assert_eq!(
		decode::<WindowSlotKey>(&other_bytes).unwrap().order_key(),
		restored.order_key(),
		"seq must not leak into the order key"
	);
}

#[test]
fn two_events_in_one_window_share_an_anchor_whatever_their_seq() {
	let duration = Duration::from_seconds(60).expect("representable span");
	let base = 1_700_000_040_000i64;

	let early = WindowSlotKey::new(ByDateTime(DateTime::from_epoch_millis(base).expect("representable")), 0);
	let late = WindowSlotKey::new(
		ByDateTime(DateTime::from_epoch_millis(base + 59_999).expect("representable")),
		u64::MAX,
	);

	let early_span = WindowSpan::for_coord(early.order_key(), duration);
	let late_span = WindowSpan::for_coord(late.order_key(), duration);

	assert_eq!(
		early_span, late_span,
		"events in the same minute must share one window regardless of seq or sub-window offset"
	);
	assert!(early_span.contains(early.order_key()));
	assert!(early_span.contains(late.order_key()));
	assert!(
		!early_span.contains(
			WindowSlotKey::new(
				ByDateTime(DateTime::from_epoch_millis(base + 60_000).expect("representable")),
				0,
			)
			.order_key()
		),
		"the next minute's first event must fall outside, or windows would overlap"
	);
}

#[test]
fn test_row_accumulator_archived_round_trip() {
	let mut acc = accumulator(&[
		SlotKind::Count {
			count_star: false,
		},
		SlotKind::Sum,
		SlotKind::Min,
		SlotKind::First,
	]);
	add(&mut acc, 1, vec![i4(5), i4(5), i4(5), i4(5)]);
	add(&mut acc, 2, vec![i4(3), i4(3), i4(3), i4(3)]);
	add(&mut acc, 3, vec![i4(9), i4(9), i4(9), i4(9)]);

	let bytes = acc.encode_state().unwrap();
	let restored = decode::<RowAccumulator>(&bytes).unwrap();

	assert_eq!(restored.finalize(), acc.finalize());
	assert_eq!(
		restored.finalize().unwrap(),
		vec![Value::Int64(3), Value::Int128(17), Value::Int32(3), Value::Int32(5)]
	);
}

fn accumulator(kinds: &[SlotKind]) -> RowAccumulator {
	RowAccumulator::new(kinds, None)
}

fn counted(kinds: &[SlotKind]) -> CountedAccumulator<RowAccumulator> {
	CountedAccumulator::new(accumulator(kinds))
}

fn one_row(contribution: Contribution) -> SlotContributions {
	one(contribution)
}

fn at_time(secs: u64, seq: u64) -> WindowSlotKey {
	WindowSlotKey::new(ByDateTime(DateTime::from_epoch_secs(secs as i64).unwrap()), seq)
}

fn dt(secs: u64) -> Value {
	Value::DateTime(DateTime::from_epoch_secs(secs as i64).unwrap())
}

#[test]
fn window_last_reports_the_newest_event_time_not_the_newest_arrival() {
	let mut a = accumulator(&[SlotKind::WindowLast]);
	a.add(one_row((at_time(30, 1), slot_row(vec![Some(dt(30))]))).slice());
	a.add(one_row((at_time(10, 2), slot_row(vec![Some(dt(10))]))).slice());
	a.add(one_row((at_time(20, 3), slot_row(vec![Some(dt(20))]))).slice());
	assert_eq!(a.finalize(), Some(vec![dt(30)]));
}

#[test]
fn removing_the_newest_row_moves_window_last_back_to_the_runner_up() {
	let mut a = accumulator(&[SlotKind::WindowLast]);
	a.add(one_row((at_time(10, 1), slot_row(vec![Some(dt(10))]))).slice());
	a.add(one_row((at_time(30, 2), slot_row(vec![Some(dt(30))]))).slice());
	a.remove(one_row((at_time(30, 2), slot_row(vec![Some(dt(30))]))).slice());
	assert_eq!(a.finalize(), Some(vec![dt(10)]));
}

#[test]
fn window_last_stores_one_entry_per_event_time_not_one_per_row() {
	let mut one = counted(&[SlotKind::WindowLast]);
	one.add(one_row((at_time(30, 0), slot_row(vec![Some(dt(30))]))).slice());
	let mut many = counted(&[SlotKind::WindowLast]);
	for seq in 0..1000 {
		many.add(one_row((at_time(30, seq), slot_row(vec![Some(dt(30))]))).slice());
	}
	let one_bytes = one.encode_state().unwrap().as_slice().len();
	let many_bytes = many.encode_state().unwrap().as_slice().len();
	assert!(
		many_bytes <= one_bytes + 8,
		"1000 rows at one event time encode to {many_bytes} bytes, one row to {one_bytes}"
	);
	assert_eq!(many.finalize(), Some(vec![dt(30)]));

	for seq in 0..999 {
		many.remove(one_row((at_time(30, seq), slot_row(vec![Some(dt(30))]))).slice());
	}
	assert_eq!(many.finalize(), Some(vec![dt(30)]), "one row at 30s is still in the window");
	many.remove(one_row((at_time(30, 999), slot_row(vec![Some(dt(30))]))).slice());
	assert!(many.is_empty(), "every row at 30s was retracted");
}

#[test]
fn a_span_slot_counts_its_rows_so_a_lone_boundary_window_still_emits() {
	let mut a = counted(&[SlotKind::WindowStart]);
	assert!(a.is_empty());
	a.add(one_row((at_time(10, 1), slot_row(vec![Some(dt(10))]))).slice());
	assert!(!a.is_empty(), "a window holding a row must not report empty");
	assert_eq!(a.finalize(), Some(vec![Value::none()]), "the value is filled from the span at emit");
	a.remove(one_row((at_time(10, 1), slot_row(vec![Some(dt(10))]))).slice());
	assert!(a.is_empty());
}

#[test]
fn a_span_slot_does_not_make_a_populated_window_look_empty() {
	let mut a = counted(&[
		SlotKind::Count {
			count_star: true,
		},
		SlotKind::WindowStart,
	]);
	a.add(one_row((at_time(10, 1), slot_row(vec![None, None]))).slice());
	assert!(!a.is_empty());
	assert_eq!(a.finalize().unwrap()[0], Value::Int64(1));
}

#[test]
fn merging_two_accumulators_keeps_the_later_window_last() {
	let mut a = accumulator(&[SlotKind::WindowLast]);
	a.add(one_row((at_time(10, 1), slot_row(vec![Some(dt(10))]))).slice());
	let mut b = accumulator(&[SlotKind::WindowLast]);
	b.add(one_row((at_time(40, 2), slot_row(vec![Some(dt(40))]))).slice());
	a.merge(&b);
	assert_eq!(a.finalize(), Some(vec![dt(40)]));
}

#[test]
fn unmerging_aged_out_slots_from_window_last_matches_a_rebuild_from_the_slots_left() {
	let rows: [&[(u64, u64)]; 4] = [&[(10, 1), (30, 2)], &[(30, 3), (30, 4)], &[(20, 5)], &[(30, 6), (25, 7)]];
	let slots: Vec<CountedAccumulator<RowAccumulator>> = rows
		.iter()
		.map(|slot| {
			let mut a = counted(&[SlotKind::WindowLast]);
			for &(secs, seq) in *slot {
				a.add(one_row((at_time(secs, seq), slot_row(vec![Some(dt(secs))]))).slice());
			}
			a
		})
		.collect();
	let mut running = counted(&[SlotKind::WindowLast]);
	for slot in &slots {
		running.merge(slot);
	}

	let mut left: Vec<usize> = (0..slots.len()).collect();
	for aged_out in [1, 0, 3, 2] {
		running.unmerge(&slots[aged_out]);
		left.retain(|&index| index != aged_out);
		let mut rebuilt = counted(&[SlotKind::WindowLast]);
		for &index in &left {
			rebuilt.merge(&slots[index]);
		}
		assert_eq!(
			running.finalize(),
			rebuilt.finalize(),
			"after aging out slot {aged_out}, slots {left:?} remain"
		);
	}
	assert!(running.is_empty(), "every slot aged out");
}

fn at(seq: u64) -> WindowSlotKey {
	WindowSlotKey::new(ByDateTime(DateTime::default()), seq)
}

fn coord(secs: u64) -> WindowSlotKey {
	WindowSlotKey::new(ByDateTime(DateTime::from_epoch_secs(secs as i64).unwrap()), secs)
}

fn add(a: &mut impl WindowAccumulator<Contributions = SlotContributions>, seq: u64, values: Vec<Option<Value>>) {
	a.add(one_row((at(seq), slot_row(values))).slice());
}

fn remove(a: &mut impl WindowAccumulator<Contributions = SlotContributions>, seq: u64, values: Vec<Option<Value>>) {
	a.remove(one_row((at(seq), slot_row(values))).slice());
}

#[test]
fn count_counts_rows_and_resets_on_empty() {
	let mut a = counted(&[SlotKind::Count {
		count_star: true,
	}]);
	assert!(a.is_empty());
	add(&mut a, 0, vec![None]);
	add(&mut a, 1, vec![None]);
	assert_eq!(a.finalize(), Some(vec![Value::Int64(2)]));
	remove(&mut a, 0, vec![None]);
	remove(&mut a, 1, vec![None]);
	assert!(a.is_empty());
	assert_eq!(a.finalize(), None);
}

#[test]
fn count_col_ignores_none() {
	let mut a = accumulator(&[SlotKind::Count {
		count_star: false,
	}]);
	add(&mut a, 0, vec![i4(5)]);
	add(&mut a, 1, vec![Some(Value::none())]);
	add(&mut a, 2, vec![i4(7)]);
	assert_eq!(a.finalize(), Some(vec![Value::Int64(2)]));
}

#[test]
fn sum_has_stable_widened_type_and_inverts() {
	let mut a = accumulator(&[SlotKind::Sum]);
	add(&mut a, 0, vec![i4(5)]);

	assert_eq!(a.finalize(), Some(vec![Value::Int128(5)]));
	add(&mut a, 1, vec![i4(3)]);
	assert_eq!(a.finalize(), Some(vec![Value::Int128(8)]));
	remove(&mut a, 1, vec![i4(3)]);
	assert_eq!(a.finalize(), Some(vec![Value::Int128(5)]));
}

#[test]
fn sum_skips_none() {
	let mut a = accumulator(&[SlotKind::Sum]);
	add(&mut a, 0, vec![i4(10)]);
	add(&mut a, 1, vec![Some(Value::none())]);
	assert_eq!(a.finalize(), Some(vec![Value::Int128(10)]));
}

#[test]
fn avg_is_decimal_and_inverts() {
	let mut a = accumulator(&[SlotKind::Avg]);
	add(&mut a, 0, vec![i4(2)]);
	add(&mut a, 1, vec![i4(3)]);

	let got = a.finalize().unwrap();
	assert!(matches!(got[0], Value::Decimal(_)), "avg is Decimal, got {:?}", got[0]);
	let expected = Value::Int128(5).checked_div(&Value::Int64(2)).unwrap();
	assert_eq!(got[0], expected);
	remove(&mut a, 1, vec![i4(3)]);
	assert_eq!(a.finalize().unwrap()[0], Value::Int128(2).checked_div(&Value::Int64(1)).unwrap());
}

#[test]
fn sum_and_avg_publish_exactly_the_type_the_slot_declares() {
	// A total published at its computed precision (avg Decimal(7,6)) lands outside the declared column type.
	for (input, value) in [
		(ValueType::Int8, Value::Int8(7)),
		(ValueType::Int32, Value::Int32(7)),
		(ValueType::Int128, Value::Int128(7)),
		(DECIMAL_5_2, Value::Decimal(Decimal::from_str("7.25").unwrap()).adopt(&DECIMAL_5_2).unwrap()),
	] {
		let mut a = accumulator(&[SlotKind::Sum, SlotKind::Avg]);
		add(&mut a, 0, vec![Some(value.clone()), Some(value.clone())]);
		add(&mut a, 1, vec![Some(value.clone()), Some(value)]);
		let got = a.finalize().unwrap();
		assert_eq!(got[0].get_type(), sum_type(&input).unwrap(), "{input:?} sum type");
		assert_eq!(got[1].get_type(), avg_type(&input).unwrap(), "{input:?} avg type");
	}
}

#[test]
fn minimum_maximum_via_multiset_invert() {
	let mut a = accumulator(&[SlotKind::Min, SlotKind::Max]);
	for (seq, v) in [5, 8, 6].into_iter().enumerate() {
		add(&mut a, seq as u64, vec![i4(v), i4(v)]);
	}
	assert_eq!(a.finalize(), Some(vec![Value::Int32(5), Value::Int32(8)]));
	remove(&mut a, 0, vec![i4(5), i4(5)]);
	assert_eq!(a.finalize(), Some(vec![Value::Int32(6), Value::Int32(8)]));
}

#[test]
fn multi_slot_row_add_remove_inverse() {
	let kinds = [
		SlotKind::Count {
			count_star: true,
		},
		SlotKind::Sum,
		SlotKind::Min,
	];
	let mut a = accumulator(&kinds);
	add(&mut a, 0, vec![None, i4(100), i4(100)]);
	let snap = a.finalize();
	add(&mut a, 1, vec![None, i4(40), i4(40)]);
	remove(&mut a, 1, vec![None, i4(40), i4(40)]);
	assert_eq!(a.finalize(), snap, "add then remove restores all slots");
}

#[test]
fn merge_equals_accumulating_all_into_one() {
	let kinds = [
		SlotKind::Count {
			count_star: true,
		},
		SlotKind::Sum,
		SlotKind::Avg,
		SlotKind::Min,
		SlotKind::Max,
	];
	let mut whole = accumulator(&kinds);
	let rows = [(10, 10, 10), (40, 40, 40), (7, 7, 7), (99, 99, 99)];
	for (seq, (s, mn, mx)) in rows.into_iter().enumerate() {
		add(&mut whole, seq as u64, vec![None, i4(s), i4(s), i4(mn), i4(mx)]);
	}

	let mut left = accumulator(&kinds);
	for (seq, (s, mn, mx)) in rows[..2].iter().enumerate() {
		add(&mut left, seq as u64, vec![None, i4(*s), i4(*s), i4(*mn), i4(*mx)]);
	}
	let mut right = accumulator(&kinds);
	for (seq, (s, mn, mx)) in rows[2..].iter().enumerate() {
		add(&mut right, (seq + 2) as u64, vec![None, i4(*s), i4(*s), i4(*mn), i4(*mx)]);
	}
	left.merge(&right);
	assert_eq!(left.finalize(), whole.finalize(), "merge of two partials must equal one combined accumulator");
}

#[test]
fn merge_into_empty_takes_other_widened_sum() {
	let kinds = [SlotKind::Sum];
	let mut empty = accumulator(&kinds);
	let mut other = accumulator(&kinds);
	add(&mut other, 0, vec![i4(5)]);
	empty.merge(&other);

	assert_eq!(empty.finalize(), Some(vec![Value::Int128(5)]));
}

#[test]
fn empty_when_all_removed() {
	let mut a = counted(&[SlotKind::Sum, SlotKind::Min]);
	add(&mut a, 0, vec![i4(1), i4(1)]);
	remove(&mut a, 0, vec![i4(1), i4(1)]);
	assert!(a.is_empty());
	assert_eq!(a.finalize(), None);
}

#[test]
fn first_last_track_endpoints_by_coordinate() {
	let mut a = RowAccumulator::new(&[SlotKind::First, SlotKind::Last], None);
	a.add(one_row((coord(20), slot_row(vec![i4(20), i4(20)]))).slice());
	a.add(one_row((coord(10), slot_row(vec![i4(10), i4(10)]))).slice());
	a.add(one_row((coord(30), slot_row(vec![i4(30), i4(30)]))).slice());
	assert_eq!(a.finalize(), Some(vec![Value::Int32(10), Value::Int32(30)]));
}

#[test]
fn an_immutable_span_folds_aged_min_max_and_drops_late_retraction() {
	let immutable = Duration::from_seconds(5).unwrap();
	let mut a = RowAccumulator::new(&[SlotKind::Max], Some(immutable));
	a.add(one_row((coord(0), slot_row(vec![i4(100)]))).slice());
	a.add(one_row((coord(10), slot_row(vec![i4(50)]))).slice());
	assert_eq!(a.finalize(), Some(vec![Value::Int32(100)]), "immutable max still dominates");

	a.remove(one_row((coord(0), slot_row(vec![i4(100)]))).slice());
	assert_eq!(
		a.finalize(),
		Some(vec![Value::Int32(100)]),
		"retraction older than the immutable span is a no-op, so the immutable max survives"
	);

	a.add(one_row((coord(12), slot_row(vec![i4(70)]))).slice());
	a.remove(one_row((coord(12), slot_row(vec![i4(70)]))).slice());
	assert_eq!(a.finalize(), Some(vec![Value::Int32(100)]));
}

#[test]
fn a_zero_immutable_span_keeps_min_max_exact_under_retraction() {
	let mut a = accumulator(&[SlotKind::Max]);
	add(&mut a, 0, vec![i4(100)]);
	add(&mut a, 1, vec![i4(50)]);
	remove(&mut a, 0, vec![i4(100)]);
	assert_eq!(a.finalize(), Some(vec![Value::Int32(50)]), "exact path retracts the old max");
}

#[test]
fn immutable_merge_matches_one_combined_accumulator() {
	let immutable = Duration::from_seconds(60).unwrap();
	let kinds = [SlotKind::Min, SlotKind::Max, SlotKind::First, SlotKind::Last];
	let rows = [(5, 30), (8, 10), (3, 50), (12, 20)];
	let mut whole = RowAccumulator::new(&kinds, Some(immutable));
	for (i, (v, _)) in rows.iter().enumerate() {
		whole.add(one_row((coord((i as u64) * 10), slot_row(vec![i4(*v), i4(*v), i4(*v), i4(*v)]))).slice());
	}
	let mut left = RowAccumulator::new(&kinds, Some(immutable));
	for (i, (v, _)) in rows[..2].iter().enumerate() {
		left.add(one_row((coord((i as u64) * 10), slot_row(vec![i4(*v), i4(*v), i4(*v), i4(*v)]))).slice());
	}
	let mut right = RowAccumulator::new(&kinds, Some(immutable));
	for (i, (v, _)) in rows[2..].iter().enumerate() {
		right.add(
			one_row((coord(((i + 2) as u64) * 10), slot_row(vec![i4(*v), i4(*v), i4(*v), i4(*v)]))).slice()
		);
	}
	left.merge(&right);
	assert_eq!(left.finalize(), whole.finalize(), "immutable merge must equal one combined accumulator");
}

#[test]
fn finalize_clamps_negative_dust_to_exact_zero_for_nonnegative_data() {
	assert_eq!(
		finalize_compensated(&Value::float64(-1e-13f64), 0.0, false),
		Value::float64(0.0f64),
		"negative dust with all-nonnegative history must clamp to exact 0"
	);
	assert_eq!(
		finalize_compensated(&Value::float64(-1e-13f64), 0.0, true),
		Value::float64(-1e-13f64),
		"seen_negative must disable the clamp"
	);
	assert_eq!(
		finalize_compensated(&Value::float64(1.0f64), -2.0, false),
		Value::float64(0.0f64),
		"the compensation term participates in the sign check"
	);
}

#[test]
fn nonnegative_churn_never_finalizes_negative() {
	let mut a = accumulator(&[SlotKind::Sum]);
	let mut pending: Vec<(u64, f64)> = Vec::new();
	let mut state = 0x9E37_79B9_7F4A_7C15u64;
	for round in 0..2_000u64 {
		state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		let dollars = ((state >> 16) % 1_000_000_000) as f64 / 100.0;
		a.add(one_row((at(round), slot_row(vec![Some(Value::float64(dollars))]))).slice());
		pending.push((round, dollars));
		if round % 2 == 1 {
			let (old_seq, old_dollars) = pending.remove(0);
			a.remove(one_row((at(old_seq), slot_row(vec![Some(Value::float64(old_dollars))]))).slice());
		}
		if let Some(out) = a.finalize() {
			let Value::Float64(got) = &out[0] else {
				panic!("sum of Float64 must stay Float64, got {:?}", out[0]);
			};
			assert!(
				got.value() >= 0.0,
				"nonnegative sum finalized negative ({}) at round {round}",
				got.value()
			);
		}
	}
}

#[test]
fn seen_negative_disables_the_zero_clamp() {
	let mut a = accumulator(&[SlotKind::Sum]);
	add(&mut a, 0, vec![Some(Value::float64(3.0f64))]);
	add(&mut a, 1, vec![Some(Value::float64(-5.0f64))]);
	let out = a.finalize().expect("two contributions");
	assert_eq!(out, vec![Value::float64(-2.0f64)], "genuinely negative sums must not be clamped");
}

#[test]
#[allow(clippy::approx_constant)]
fn kahan_compensation_preserves_small_terms_across_cancellation() {
	let mut a = accumulator(&[SlotKind::Sum]);
	add(&mut a, 0, vec![Some(Value::float64(1e16f64))]);
	add(&mut a, 1, vec![Some(Value::float64(3.14f64))]);
	remove(&mut a, 0, vec![Some(Value::float64(1e16f64))]);
	let out = a.finalize().expect("one contribution remains");
	assert_eq!(out, vec![Value::float64(3.14f64)], "compensation must preserve the small term exactly");
}

#[test]
#[allow(clippy::approx_constant)]
fn sum_returns_none_after_float_churn_empties_it() {
	let mut a = counted(&[SlotKind::Sum]);
	add(&mut a, 0, vec![Some(Value::float64(1e16f64))]);
	add(&mut a, 1, vec![Some(Value::float64(3.14f64))]);
	remove(&mut a, 0, vec![Some(Value::float64(1e16f64))]);
	remove(&mut a, 1, vec![Some(Value::float64(3.14f64))]);
	assert!(a.is_empty());
	assert_eq!(a.finalize(), None, "an emptied sum must be none, not float dust");
}

#[test]
fn kahan_sum_tracks_an_exact_cents_oracle_through_mixed_magnitude_churn() {
	let mut a = accumulator(&[SlotKind::Sum]);
	let mut oracle_cents: i128 = 0;
	let mut pending: Vec<(u64, i64)> = Vec::new();
	let mut state = 0x243F_6A88_85A3_08D3u64;
	for (seq, round) in (0u64..).zip(0..5_000u64) {
		state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		let cents = ((state >> 16) % 1_000_000_000) as i64 + 1;
		let dollars = cents as f64 / 100.0;
		add(&mut a, seq, vec![Some(Value::float64(dollars))]);
		oracle_cents += cents as i128;
		pending.push((seq, cents));
		if round % 3 == 2 {
			let (old_seq, old_cents) = pending.remove(0);
			let old_dollars = old_cents as f64 / 100.0;
			remove(&mut a, old_seq, vec![Some(Value::float64(old_dollars))]);
			oracle_cents -= old_cents as i128;
		}
	}
	let out = a.finalize().expect("pending contributions remain");
	let Value::Float64(got) = &out[0] else {
		panic!("sum of Float64 must stay Float64, got {:?}", out[0]);
	};
	let expected = oracle_cents as f64 / 100.0;
	let tolerance = expected.abs() * 1e-12;
	assert!(
		(got.value() - expected).abs() <= tolerance,
		"compensated sum {} drifted from exact oracle {} by more than {}",
		got.value(),
		expected,
		tolerance
	);
}

#[test]
fn unmerge_inverts_merge_for_all_invertible_slot_kinds() {
	let kinds = [
		SlotKind::Count {
			count_star: true,
		},
		SlotKind::Sum,
		SlotKind::Avg,
		SlotKind::Min,
		SlotKind::Max,
	];
	let mut base = accumulator(&kinds);
	add(&mut base, 0, vec![i4(10), i4(10), i4(10), i4(10), i4(10)]);
	add(&mut base, 1, vec![i4(4), i4(4), i4(4), i4(4), i4(4)]);
	let snapshot = base.finalize();

	let mut other = accumulator(&kinds);
	add(&mut other, 2, vec![i4(7), i4(7), i4(7), i4(7), i4(7)]);
	add(&mut other, 3, vec![i4(1), i4(1), i4(1), i4(1), i4(1)]);

	let mut all_in_one = accumulator(&kinds);
	add(&mut all_in_one, 0, vec![i4(10), i4(10), i4(10), i4(10), i4(10)]);
	add(&mut all_in_one, 1, vec![i4(4), i4(4), i4(4), i4(4), i4(4)]);
	add(&mut all_in_one, 2, vec![i4(7), i4(7), i4(7), i4(7), i4(7)]);
	add(&mut all_in_one, 3, vec![i4(1), i4(1), i4(1), i4(1), i4(1)]);

	base.merge(&other);
	assert_eq!(
		base.finalize(),
		all_in_one.finalize(),
		"merge must be indistinguishable from accumulating everything into one"
	);
	base.unmerge(&other);
	assert_eq!(base.finalize(), snapshot, "unmerge must restore the pre-merge state exactly");
}

#[test]
fn unmerge_to_empty_resets_sum_exactly() {
	let kinds = [SlotKind::Sum];
	let mut running = counted(&kinds);
	let mut coord_state = counted(&kinds);
	add(&mut coord_state, 0, vec![Some(Value::float64(0.1f64))]);
	add(&mut coord_state, 1, vec![Some(Value::float64(0.2f64))]);
	running.merge(&coord_state);
	running.unmerge(&coord_state);
	assert!(running.is_empty(), "unmerging the only coord must empty the running accumulator");
	assert_eq!(running.finalize(), None);
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "Sum remove from an empty slot")]
fn sum_remove_from_an_empty_slot_is_a_named_assertion() {
	let mut a = accumulator(&[SlotKind::Sum]);
	remove(&mut a, 0, vec![i4(5)]);
}

fn digest_kind(accuracy: Option<u32>) -> SlotKind {
	SlotKind::Digest {
		accuracy,
	}
}

fn f8(v: f64) -> Option<Value> {
	Some(Value::float64(v))
}

fn oracle(inner: ScalarType, accuracy: u32, values: &[Value]) -> Digest {
	let mut digest = Digest::new(inner, accuracy).unwrap();
	for value in values {
		digest.add_value(value).unwrap();
	}
	digest
}

fn digest_value(digest: Digest) -> Value {
	Value::Digest(Box::new(digest))
}

fn state_bytes(a: &RowAccumulator) -> Vec<u8> {
	a.encode_state().unwrap().as_slice().to_vec()
}

struct Lcg(u64);

impl Lcg {
	fn next(&mut self) -> u64 {
		self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		self.0 >> 33
	}
}

#[test]
fn a_digest_slot_is_none_until_a_value_and_add_then_remove_restores_the_empty_state() {
	let fresh = counted(&[digest_kind(Some(PPM))]);
	assert_eq!(fresh.inner().slots[0].finalize(), Value::none(), "a slot with no value must finalize none");
	let mut a = fresh.clone();
	let probe = (at(0), slot_row(vec![f8(5.0)]));
	drive(&mut a, &[Op::Add(probe.clone())]);
	assert_eq!(a.finalize(), Some(vec![digest_value(oracle(ScalarType::Float64, PPM, &[Value::float64(5.0)]))]));
	drive(&mut a, &[Op::Remove(probe)]);
	assert!(a.is_empty());
	assert_eq!(a.finalize(), None);
	assert_eq!(
		state_bytes(a.inner()),
		state_bytes(fresh.inner()),
		"add then remove must encode exactly as the empty slot"
	);
}

#[test]
fn a_digest_slot_skips_none_and_equals_an_oracle_through_seeded_add_remove_churn() {
	let mut a = accumulator(&[digest_kind(Some(PPM))]);
	let mut live: Vec<(u64, f64)> = Vec::new();
	#[allow(clippy::unusual_byte_groupings)]
	let mut rng = Lcg(0x5EED_D16E_57u64);
	for seq in 0..3_000u64 {
		let roll = rng.next();
		if roll.is_multiple_of(5) {
			a.add(one_row((at(seq), slot_row(vec![Some(Value::none())]))).slice());
			continue;
		}
		if roll.is_multiple_of(3) && !live.is_empty() {
			let (old_seq, old) = live.swap_remove((rng.next() % live.len() as u64) as usize);
			a.remove(one_row((at(old_seq), slot_row(vec![f8(old)]))).slice());
		} else {
			let v = match rng.next() % 4 {
				0 => 0.0,
				1 => -((rng.next() % 1_000_000) as f64) / 7.0,
				_ => (rng.next() % 1_000_000) as f64 / 3.0,
			};
			a.add(one_row((at(seq), slot_row(vec![f8(v)]))).slice());
			live.push((seq, v));
		}
		if seq % 97 == 0 {
			let values: Vec<Value> = live.iter().map(|(_, v)| Value::float64(*v)).collect();
			let expected = if values.is_empty() {
				Value::none()
			} else {
				digest_value(oracle(ScalarType::Float64, PPM, &values))
			};
			assert_eq!(a.slots[0].finalize(), expected, "digest diverged from the live rows at step {seq}");
		}
	}
}

#[test]
fn unmerging_a_digest_slot_restores_the_running_state_and_merge_equals_one_accumulator() {
	let kinds = [digest_kind(Some(PPM)), SlotKind::Sum];
	let mut base = accumulator(&kinds);
	let mut other = accumulator(&kinds);
	let mut whole = accumulator(&kinds);
	for (seq, v) in [(0, 1.5), (1, -2.0), (2, 0.0)] {
		base.add(one_row((at(seq), slot_row(vec![f8(v), f8(v)]))).slice());
		whole.add(one_row((at(seq), slot_row(vec![f8(v), f8(v)]))).slice());
	}
	for (seq, v) in [(3, 900.0), (4, 1.5)] {
		other.add(one_row((at(seq), slot_row(vec![f8(v), f8(v)]))).slice());
		whole.add(one_row((at(seq), slot_row(vec![f8(v), f8(v)]))).slice());
	}
	let snapshot = state_bytes(&base);
	base.merge(&other);
	assert_eq!(base.finalize(), whole.finalize(), "merge must equal accumulating every row into one");
	base.unmerge(&other);
	assert_eq!(state_bytes(&base), snapshot, "unmerge must restore the pre-merge state byte for byte");

	let lone_kinds = [digest_kind(Some(PPM))];
	let mut lone = accumulator(&lone_kinds);
	for (seq, v) in [(0, 1.5), (1, -2.0), (2, 0.0)] {
		lone.add(one_row((at(seq), slot_row(vec![f8(v)]))).slice());
	}
	let mut running = accumulator(&lone_kinds);
	running.merge(&lone);
	running.unmerge(&lone);
	assert_eq!(
		state_bytes(&running),
		state_bytes(&accumulator(&lone_kinds)),
		"unmerging the only part must empty it"
	);
}

#[test]
fn a_digest_input_merges_on_add_and_unmerges_on_remove() {
	let first = oracle(ScalarType::Int32, PPM, &[Value::Int32(1), Value::Int32(2), Value::Int32(3)]);
	let second = oracle(ScalarType::Int32, PPM, &[Value::Int32(10), Value::Int32(2_000)]);
	let fresh = accumulator(&[digest_kind(None)]);
	let mut a = fresh.clone();
	a.add(one_row((at(0), slot_row(vec![Some(digest_value(first.clone()))]))).slice());
	a.add(one_row((at(1), slot_row(vec![Some(digest_value(second.clone()))]))).slice());
	let all = [1, 2, 3, 10, 2_000].map(Value::Int32);
	assert_eq!(a.finalize(), Some(vec![digest_value(oracle(ScalarType::Int32, PPM, &all))]));
	a.remove(one_row((at(0), slot_row(vec![Some(digest_value(first))]))).slice());
	assert_eq!(a.finalize(), Some(vec![digest_value(second.clone())]));
	a.remove(one_row((at(1), slot_row(vec![Some(digest_value(second))]))).slice());
	assert_eq!(state_bytes(&a), state_bytes(&fresh), "removing every merged digest must return the empty slot");
}

#[test]
#[should_panic(expected = "cannot merge digest(Float64, 10000 ppm) with digest(Float64, 50000 ppm)")]
fn merging_digests_of_different_accuracy_in_one_slot_is_a_named_failure() {
	let mut a = accumulator(&[digest_kind(None)]);
	a.add(one_row((
		at(0),
		slot_row(vec![Some(digest_value(oracle(ScalarType::Float64, PPM, &[Value::float64(1.0)])))]),
	))
	.slice());
	a.add(one_row((
		at(1),
		slot_row(vec![Some(digest_value(oracle(ScalarType::Float64, 50_000, &[Value::float64(1.0)])))]),
	))
	.slice());
}

#[test]
fn a_duration_digest_slot_keeps_its_duration_inner_type_through_remove() {
	let values: Vec<Value> =
		[3, 7_200, 25 * 3_600].iter().map(|s| Value::Duration(Duration::from_seconds(*s).unwrap())).collect();
	let mut a = accumulator(&[digest_kind(Some(1_000))]);
	for (seq, value) in values.iter().enumerate() {
		a.add(one_row((at(seq as u64), slot_row(vec![Some(value.clone())]))).slice());
	}
	a.remove(one_row((at(0), slot_row(vec![Some(values[0].clone())]))).slice());
	let out = a.finalize().expect("two durations remain");
	let Value::Digest(digest) = &out[0] else {
		panic!("a digest slot must finalize a digest, got {:?}", out[0]);
	};
	assert_eq!(digest.inner(), ScalarType::Duration);
	assert_eq!(**digest, oracle(ScalarType::Duration, 1_000, &values[1..]));
}

#[test]
fn a_row_of_only_none_values_keeps_its_group_until_the_row_is_retracted() {
	let kinds = [
		SlotKind::Sum,
		SlotKind::Count {
			count_star: false,
		},
		digest_kind(Some(PPM)),
	];
	let mut a = counted(&kinds);
	let row = (at(0), slot_row(vec![Some(Value::none()), Some(Value::none()), Some(Value::none())]));
	a.add(one_row(row.clone()).slice());
	assert!(!a.is_empty(), "a group holding a row must not report empty");
	assert_eq!(a.finalize(), Some(vec![Value::none(), Value::Int64(0), Value::none()]));
	let mut running = counted(&kinds);
	running.merge(&a);
	assert_eq!(running.finalize(), a.finalize(), "a merged all-none part must keep the running group");
	running.unmerge(&a);
	assert!(running.is_empty(), "unmerging the only all-none part must empty the running group");
	a.remove(one_row(row).slice());
	assert!(a.is_empty(), "a group whose rows were all retracted must disappear");
	assert_eq!(a.finalize(), None);
}

#[test]
#[should_panic(expected = "RowAccumulator remove of a row it never added")]
fn removing_a_row_that_was_never_added_is_a_named_failure() {
	let mut a = accumulator(&[SlotKind::Count {
		count_star: true,
	}]);
	a.remove(one_row((at(0), slot_row(vec![None]))).slice());
}

fn one_event_at_a_time(
	a: &mut CountedAccumulator<RowAccumulator>,
	events: &[(AccumulatorOp, Contribution)],
) -> Applied {
	let mut applied = Applied::default();
	for (op, contribution) in events {
		match op {
			AccumulatorOp::Add => a.add(one_row(contribution.clone()).slice()),
			AccumulatorOp::Remove => {
				if a.is_empty() {
					applied.dropped += 1;
					continue;
				}
				a.remove(one_row(contribution.clone()).slice());
			}
		}
		applied.touched = true;
	}
	applied
}

#[test]
fn applying_a_random_event_list_at_once_leaves_the_state_bit_identical_to_one_event_at_a_time() {
	let kinds = [
		SlotKind::Count {
			count_star: false,
		},
		SlotKind::Count {
			count_star: true,
		},
		SlotKind::Sum,
		SlotKind::Avg,
		SlotKind::Min,
		SlotKind::Max,
		SlotKind::First,
		SlotKind::Last,
		SlotKind::WindowStart,
		digest_kind(Some(PPM)),
	];
	let magnitudes = [1e16, 1.0, -1e16, 0.1, -3.7, 2.5e-8, 7e12];
	for seed in 0..64u64 {
		let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
		let mut batched = CountedAccumulator::new(accumulator(&kinds));
		let mut stepped = CountedAccumulator::new(accumulator(&kinds));
		let mut live: Vec<Contribution> = Vec::new();
		let mut seq = 0u64;
		for round in 0..40 {
			let width = 1 + (rng.next() % 6) as usize;
			let columns: Vec<SlotColumn> = (0..kinds.len())
				.map(|_| {
					slot_column(
						(0..width)
							.map(|_| match rng.next() % 5 {
								0 => Value::none(),
								_ => Value::float64(
									magnitudes[(rng.next() % 7) as usize]
										* (1 + rng.next() % 9) as f64,
								),
							})
							.collect(),
					)
				})
				.collect();
			let batch = Arc::new(SlotColumns(columns));
			let mut events = Vec::new();
			let mut fresh = 0;
			for _ in 0..rng.next() % 12 {
				match rng.next() % 3 {
					0 if !live.is_empty() => {
						let index = (rng.next() % live.len() as u64) as usize;
						events.push((AccumulatorOp::Remove, live.swap_remove(index)));
					}
					0 => events.push((
						AccumulatorOp::Remove,
						(at(u64::MAX), SlotRow::new(batch.clone(), 0, DateTime::default())),
					)),
					_ if fresh < width => {
						let contribution = (
							at(seq),
							SlotRow::new(batch.clone(), fresh, DateTime::default()),
						);
						seq += 1;
						fresh += 1;
						live.push(contribution.clone());
						events.push((AccumulatorOp::Add, contribution));
					}
					_ => {}
				}
			}
			let want = one_event_at_a_time(&mut stepped, &events);
			let got = batched.apply(&accumulator_events(events.iter().cloned()));
			assert_eq!(got, want, "seed {seed} round {round}: touched / dropped differ");
			assert_eq!(
				batched.encode_state().unwrap(),
				stepped.encode_state().unwrap(),
				"seed {seed} round {round}: state bytes differ"
			);
			assert_eq!(batched.finalize(), stepped.finalize(), "seed {seed} round {round}");
		}
	}
}
