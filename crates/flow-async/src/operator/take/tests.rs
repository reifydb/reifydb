// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{envelope::Envelope, pod::EncodedPodRow};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::change::Change,
};
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{layout_of, row_values, rows_of},
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::{
	codec::{TakeInput, decode_take_row, encode_take_rows, row_shape_for},
	*,
};
use crate::{
	operator::{HostOperator, host::TxnHostContext},
	transaction::{deferred::DeferredTransaction, tests::FlowTxn},
};

fn stamped_layout(stamps: &[SystemColumn]) -> RowLayout {
	let mut columns = vec![
		("n", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
	];
	for column in stamps {
		columns.push((column.name(), TypeSpec::bare(ValueType::DateTime)));
	}
	layout_of(&columns)
}

fn row_layout() -> RowLayout {
	stamped_layout(&[SystemColumn::Time])
}

fn stamped(n: i32, rn: u64, stamps: Vec<(SystemColumn, DateTime)>) -> Vec<Row> {
	let mut values = vec![("n", Value::Int32(n)), (SystemColumn::RowNumbers.name(), Value::Uint64(rn))];
	for (column, at) in &stamps {
		values.push((column.name(), Value::DateTime(*at)));
	}
	let layout = stamped_layout(&stamps.iter().map(|(column, _)| *column).collect::<Vec<_>>());
	rows_of(&layout, vec![values])
}

fn row(n: i32, rn: u64, born_nanos: i64) -> Vec<Row> {
	let at = DateTime::from_nanos(born_nanos);
	stamped(n, rn, vec![(SystemColumn::Time, at)])
}

fn stamped_row(rn: u64, time: Option<i64>) -> (RowLayout, Vec<Row>) {
	let stamps: Vec<_> = time.map(|time| (SystemColumn::Time, DateTime::from_nanos(time))).into_iter().collect();
	let layout = stamped_layout(&stamps.iter().map(|(column, _)| *column).collect::<Vec<_>>());
	(layout, stamped(rn as i32, rn, stamps))
}

fn take_input((layout, rows): (RowLayout, Vec<Row>)) -> (RowLayout, TakeInput) {
	(layout.clone(), TakeInput::new(layout, rows.into()).unwrap())
}

fn feed(op: &mut TakeOperator, txn: &mut DeferredTransaction, cols: Vec<Row>) -> Vec<Diff> {
	let operator = op.plan.operator;
	let change = Change::from_flow(
		operator,
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::insert(cols)],
		DateTime::from_nanos(0),
	);
	op.apply(&mut TxnHostContext::new(txn, operator), change).unwrap().diffs.iter().cloned().collect()
}

fn feed_update(op: &mut TakeOperator, txn: &mut DeferredTransaction, pre: Vec<Row>, post: Vec<Row>) -> Vec<Diff> {
	let operator = op.plan.operator;
	let change = Change::from_flow(
		operator,
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::update(pre, post)],
		DateTime::from_nanos(0),
	);
	op.apply(&mut TxnHostContext::new(txn, operator), change).unwrap().diffs.iter().cloned().collect()
}

fn updates(diffs: &[Diff]) -> usize {
	diffs.iter().filter(|d| matches!(d, Diff::Update { .. })).count()
}

fn row_number(value: Value) -> u64 {
	match value {
		Value::Uint64(n) => n,
		other => panic!("a row number must be a uint64, got {other:?}"),
	}
}

fn removed(diffs: &[Diff]) -> Vec<u64> {
	diffs.iter()
		.filter_map(|d| match d {
			Diff::Remove {
				pre,
				..
			} => Some(row_values(&row_layout(), pre, SystemColumn::RowNumbers.name())
				.into_iter()
				.map(row_number)
				.collect::<Vec<_>>()),
			_ => None,
		})
		.flatten()
		.collect()
}

fn inserted(diffs: &[Diff]) -> Vec<u64> {
	diffs.iter()
		.filter_map(|d| match d {
			Diff::Insert {
				post,
				..
			} => Some(row_values(&row_layout(), post, SystemColumn::RowNumbers.name())
				.into_iter()
				.map(row_number)
				.collect::<Vec<_>>()),
			_ => None,
		})
		.flatten()
		.collect()
}

#[test]
fn a_row_older_than_the_whole_window_is_never_announced() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 2);

	feed(&mut op, &mut txn, row(10, 10, 1_000));
	feed(&mut op, &mut txn, row(11, 11, 2_000));
	let diffs = feed(&mut op, &mut txn, row(7, 7, 500));

	assert!(diffs.is_empty(), "a row older than every live row must produce no diff, got {:?}", diffs);
}

#[test]
fn a_newest_first_feed_never_evicts_a_row_it_just_admitted() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 2);

	let first = feed(&mut op, &mut txn, row(3, 3, 3_000));
	let second = feed(&mut op, &mut txn, row(2, 2, 2_000));
	let third = feed(&mut op, &mut txn, row(1, 1, 1_000));

	assert_eq!(inserted(&first), vec![3]);
	assert_eq!(inserted(&second), vec![2]);
	assert!(third.is_empty(), "the oldest row cannot enter a full window, got {:?}", third);
	assert!(
		removed(&first).is_empty() && removed(&second).is_empty() && removed(&third).is_empty(),
		"nothing may be evicted while the window is filling from newest to oldest"
	);
}

#[test]
fn every_stamp_survives_the_take_row_round_trip_unchanged() {
	let (layout, input) = take_input(stamped_row(7, Some(3_000)));
	let shape = row_shape_for(&mut None, &input);
	let encoded = encode_take_rows(&shape, &input).unwrap().remove(0);
	let decoded = [decode_take_row(&shape, &layout, RowNumber(7), &encoded).unwrap()];

	let read = |column: SystemColumn| row_values(&layout, &decoded, column.name());
	assert_eq!(read(SystemColumn::Time), vec![Value::DateTime(DateTime::from_nanos(3_000))]);
	assert_eq!(read(SystemColumn::RowNumbers), vec![Value::Uint64(7)]);
	assert_eq!(row_values(&layout, &decoded, "n")[0], Value::Int32(7));
}

#[test]
fn a_row_without_a_time_is_refused_by_the_take_encoder() {
	// Take ranks rows by #time, so a timeless row must fail loud rather than be stored with an invented instant.
	let (_, input) = take_input(stamped_row(9, None));
	let shape = row_shape_for(&mut None, &input);
	let message = encode_take_rows(&shape, &input)
		.expect_err("a row without #time must not be encoded")
		.diagnostic()
		.message;

	assert!(message.contains(SystemColumn::Time.name()), "the refusal must name #time, got {message}");
}

#[test]
fn the_take_envelope_header_is_nine_bytes() {
	// Exactly the flags byte plus one instant; a wider header means a dropped stamp came back.
	let (_, timed) = take_input(stamped_row(1, Some(3_000)));
	let timed_bytes = encode_take_rows(&row_shape_for(&mut None, &timed), &timed).unwrap().remove(0);

	assert_eq!(Envelope::try_view(EncodedPodRow::view(&timed_bytes)).unwrap().header_size(), 9);
}

#[test]
fn an_evicted_row_reaches_the_subscriber_with_its_stamps_intact() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 2);

	feed(&mut op, &mut txn, row(1, 1, 1_000));
	feed(&mut op, &mut txn, row(2, 2, 2_000));
	let diffs = feed(&mut op, &mut txn, row(3, 3, 3_000));

	assert_eq!(removed(&diffs), vec![1]);
	let Some(Diff::Remove {
		pre,
		..
	}) = diffs.iter().find(|d| matches!(d, Diff::Remove { .. }))
	else {
		panic!("admitting a newer row into a full window must evict the oldest one");
	};
	let layout = row_layout();
	assert_eq!(
		row_values(&layout, pre, SystemColumn::Time.name()),
		vec![Value::DateTime(DateTime::from_nanos(1_000))]
	);
}

#[test]
fn a_candidate_updated_to_the_newest_time_enters_and_evicts_the_oldest_held_row() {
	// An update that moves #time must re-rank the row, otherwise live and backfilled takes hold different rows.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 2);
	feed(&mut op, &mut txn, row(10, 10, 1_000));
	feed(&mut op, &mut txn, row(11, 11, 2_000));
	feed(&mut op, &mut txn, row(7, 7, 500));

	let diffs = feed_update(&mut op, &mut txn, row(7, 7, 500), row(8, 7, 3_000));

	assert_eq!(inserted(&diffs), vec![7]);
	assert_eq!(removed(&diffs), vec![10]);
}

#[test]
fn a_held_row_updated_below_the_newest_candidate_swaps_places_with_it() {
	// An event-time update may move #time back; a held row older than a candidate must leave the take.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 2);
	feed(&mut op, &mut txn, row(10, 10, 1_000));
	feed(&mut op, &mut txn, row(11, 11, 2_000));
	feed(&mut op, &mut txn, row(7, 7, 500));

	let diffs = feed_update(&mut op, &mut txn, row(11, 11, 2_000), row(12, 11, 400));

	assert_eq!(removed(&diffs), vec![11]);
	assert_eq!(inserted(&diffs), vec![7]);
	assert_eq!(updates(&diffs), 0, "a row that leaves the take must not also be announced as updated");
}

#[test]
fn a_held_row_updated_to_a_newer_time_stays_one_update() {
	// A held row that stays held must surface as one update, never as a remove and an insert.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 2);
	feed(&mut op, &mut txn, row(10, 10, 1_000));
	feed(&mut op, &mut txn, row(11, 11, 2_000));
	feed(&mut op, &mut txn, row(7, 7, 500));

	let moved = feed_update(&mut op, &mut txn, row(10, 10, 1_000), row(20, 10, 2_500));
	let kept = feed_update(&mut op, &mut txn, row(11, 11, 2_000), row(21, 11, 2_000));

	for diffs in [&moved, &kept] {
		assert_eq!(updates(diffs), 1);
		assert!(inserted(diffs).is_empty() && removed(diffs).is_empty(), "got {:?}", diffs);
	}
	let after = feed_update(&mut op, &mut txn, row(7, 7, 500), row(8, 7, 2_200));
	assert_eq!(removed(&after), vec![11], "the moved row must rank by its new time, so row 11 is now the oldest");
	assert_eq!(inserted(&after), vec![7]);
}

fn replay(held: &mut BTreeMap<u64, (Value, Value)>, diffs: &[Diff]) {
	// A subscriber applies diffs in order; an update or remove of a row it does not hold is a broken stream.
	let layout = row_layout();
	let cells = |rows: &[Row]| -> Vec<(u64, (Value, Value))> {
		let numbers = row_values(&layout, rows, SystemColumn::RowNumbers.name());
		let times = row_values(&layout, rows, SystemColumn::Time.name());
		let values = row_values(&layout, rows, "n");
		numbers.into_iter().map(row_number).zip(values.into_iter().zip(times)).collect()
	};
	for diff in diffs {
		match diff {
			Diff::Insert {
				post,
				..
			} => {
				for (number, cell) in cells(post) {
					assert_eq!(held.insert(number, cell), None, "row {number} was inserted twice");
				}
			}
			Diff::Update {
				pre,
				post,
				..
			} => {
				for ((number, old), (_, new)) in cells(pre).into_iter().zip(cells(post)) {
					let known = held.insert(number, new);
					assert_eq!(known, Some(old), "row {number} was updated from another value");
				}
			}
			Diff::Remove {
				pre,
				..
			} => {
				for (number, old) in cells(pre) {
					let known = held.remove(&number).map(|(value, _)| value);
					assert_eq!(known, Some(old.0), "row {number} was removed with another value");
				}
			}
		}
	}
}

#[test]
fn a_held_row_updated_and_then_evicted_by_the_same_diff_leaves_the_subscriber() {
	// The update must be announced before the removal, otherwise it writes the evicted row back.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 1);
	let mut held = BTreeMap::new();
	replay(&mut held, &feed(&mut op, &mut txn, row(10, 1, 1_000)));
	replay(&mut held, &feed(&mut op, &mut txn, row(20, 2, 2_000)));

	let pre = [row(20, 2, 2_000), row(10, 1, 1_000)].concat();
	let post = [row(21, 2, 2_000), row(11, 1, 3_000)].concat();
	replay(&mut held, &feed_update(&mut op, &mut txn, pre, post));

	assert_eq!(held.into_keys().collect::<Vec<_>>(), vec![1], "a take of one must leave one row");
}

#[test]
fn a_held_row_updated_and_then_evicted_by_a_pruned_row_leaves_the_subscriber() {
	// A pruned row re-enters as a new one, so it must evict in the same order as a re-ranked candidate.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 1);
	let mut held = BTreeMap::new();
	for number in 1..=6u64 {
		replay(&mut held, &feed(&mut op, &mut txn, row(number as i32, number, number as i64 * 1_000)));
	}

	let pre = [row(6, 6, 6_000), row(1, 1, 1_000)].concat();
	let post = [row(60, 6, 6_000), row(10, 1, 9_000)].concat();
	replay(&mut held, &feed_update(&mut op, &mut txn, pre, post));

	assert_eq!(held.into_keys().collect::<Vec<_>>(), vec![1], "a take of one must leave one row");
}

#[test]
fn updates_of_many_rows_at_once_always_leave_the_newest_rows() {
	// Every order of value and time moves inside one diff must replay to exactly the newest rows.
	for seed in 1..=300u64 {
		let mut random = seed.wrapping_mul(0x9E3779B97F4A7C15) | 1;
		let mut next = |bound: u64| {
			random ^= random << 13;
			random ^= random >> 7;
			random ^= random << 17;
			random % bound
		};
		let limit = 1 + next(3) as usize;
		let count = 2 + next(limit as u64 * 5 - 1);
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), limit);
		let mut held = BTreeMap::new();
		let mut live: BTreeMap<u64, (i32, i64)> =
			(1..=count).map(|number| (number, (0, 1_000 * (1 + next(9) as i64)))).collect();
		let first = live.iter().map(|(number, (n, time))| row(*n, *number, *time)).collect::<Vec<_>>().concat();
		replay(&mut held, &feed(&mut op, &mut txn, first));

		for step in 1..=6 {
			let mut picked: Vec<u64> = live.keys().copied().filter(|_| next(2) == 0).collect();
			if next(2) == 0 {
				picked.reverse();
			}
			let (mut pre, mut post) = (Vec::new(), Vec::new());
			for number in picked {
				let (n, time) = live[&number];
				let moved = if next(2) == 0 {
					time
				} else {
					1_000 * (1 + next(9) as i64)
				};
				pre.extend(row(n, number, time));
				post.extend(row(step, number, moved));
				live.insert(number, (step, moved));
			}
			replay(&mut held, &feed_update(&mut op, &mut txn, pre, post));

			let mut newest: Vec<(i64, u64)> =
				live.iter().map(|(number, (_, time))| (*time, *number)).collect();
			newest.sort_unstable_by(|a, b| b.cmp(a));
			newest.truncate(limit);
			let expected: BTreeMap<u64, (Value, Value)> = newest
				.into_iter()
				.map(|(time, number)| {
					let at = DateTime::from_nanos(time);
					(number, (Value::Int32(live[&number].0), Value::DateTime(at)))
				})
				.collect();
			assert_eq!(held, expected, "seed {seed} step {step} limit {limit}");
		}
	}
}

#[test]
fn a_held_row_updated_twice_by_one_diff_replays_in_order() {
	// The second update moves the time; the first must still come before it, otherwise the old value wins.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 2);
	let mut held = BTreeMap::new();
	replay(&mut held, &feed(&mut op, &mut txn, row(10, 1, 1_000)));

	let pre = [row(10, 1, 1_000), row(11, 1, 1_000)].concat();
	let post = [row(11, 1, 1_000), row(12, 1, 2_000)].concat();
	replay(&mut held, &feed_update(&mut op, &mut txn, pre, post));

	assert_eq!(held[&1], (Value::Int32(12), Value::DateTime(DateTime::from_nanos(2_000))));
}

#[test]
fn an_update_that_evicts_nothing_announces_new_rows_first_and_updates_in_input_order() {
	// A history view numbers its rows by this order, so it must never depend on a hash.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(Some(row_layout()), OperatorId(1), 20);
	let order = [5u64, 2, 9, 1, 8, 3, 7, 4, 6];
	let of = |n: i32| order.iter().map(|number| row(n, *number, 1_000)).collect::<Vec<_>>().concat();
	feed(&mut op, &mut txn, of(0));

	let pre = [of(0), row(0, 30, 2_000)].concat();
	let post = [of(1), row(1, 30, 2_000)].concat();
	let diffs = feed_update(&mut op, &mut txn, pre, post);

	let [
		Diff::Insert {
			post: new,
			..
		},
		Diff::Update {
			post: updated,
			..
		},
	] = diffs.as_slice()
	else {
		panic!("expected one insert and then one update, got {diffs:?}");
	};
	let numbers = |rows: &[Row]| -> Vec<u64> {
		row_values(&row_layout(), rows, SystemColumn::RowNumbers.name()).into_iter().map(row_number).collect()
	};
	assert_eq!(numbers(new), vec![30]);
	assert_eq!(numbers(updated), order);
}
