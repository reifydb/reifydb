// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::change::Change,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::{batch_of, column_values, layout_of, rows_of};
use reifydb_value::value::{
	Value,
	system_columns::{row_numbers, system_column, time},
	value_type::ValueType,
};

use super::*;
use crate::{
	operator::{HostOperator, host::TxnHostContext},
	transaction::{deferred::DeferredTransaction, tests::FlowTxn},
};

fn stamped(n: i32, rn: u64, stamps: Vec<(SystemColumn, DateTime)>) -> RecordBatch {
	let mut columns = vec![("n", ValueType::Int32), (SystemColumn::RowNumbers.name(), ValueType::Uint64)];
	let mut values = vec![("n", Value::Int32(n)), (SystemColumn::RowNumbers.name(), Value::Uint64(rn))];
	for (column, at) in &stamps {
		columns.push((column.name(), ValueType::DateTime));
		values.push((column.name(), Value::DateTime(*at)));
	}
	let layout = layout_of(&columns);
	batch_of(&layout, &rows_of(&layout, vec![values]))
}

fn row(n: i32, rn: u64, born_nanos: i64) -> RecordBatch {
	let at = DateTime::from_nanos(born_nanos);
	stamped(n, rn, vec![(SystemColumn::CreatedAt, at), (SystemColumn::UpdatedAt, at), (SystemColumn::Time, at)])
}

fn stamped_row(rn: u64, created: i64, updated: i64, time: Option<i64>) -> RecordBatch {
	let mut stamps = vec![
		(SystemColumn::CreatedAt, DateTime::from_nanos(created)),
		(SystemColumn::UpdatedAt, DateTime::from_nanos(updated)),
	];
	stamps.extend(time.map(|time| (SystemColumn::Time, DateTime::from_nanos(time))));
	stamped(rn as i32, rn, stamps)
}

fn feed(op: &mut TakeOperator, txn: &mut DeferredTransaction, cols: RecordBatch) -> Vec<Diff> {
	let operator = op.plan.operator;
	let change = Change::from_flow(
		operator,
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::insert(cols)],
		DateTime::from_nanos(0),
	);
	op.apply(&mut TxnHostContext::new(txn, operator), change).unwrap().diffs.to_vec()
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
			} => Some(column_values(pre, SystemColumn::RowNumbers.name())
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
			} => Some(column_values(post, SystemColumn::RowNumbers.name())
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
	let mut op = TakeOperator::new(None, OperatorId(1), 2);

	feed(&mut op, &mut txn, row(10, 10, 1_000));
	feed(&mut op, &mut txn, row(11, 11, 2_000));
	let diffs = feed(&mut op, &mut txn, row(7, 7, 500));

	assert!(diffs.is_empty(), "a row older than every live row must produce no diff, got {:?}", diffs);
}

#[test]
fn a_newest_first_feed_never_evicts_a_row_it_just_admitted() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(None, OperatorId(1), 2);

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
	let cols = stamped_row(7, 1_000, 2_000, Some(3_000));
	let shape = row_shape_from_columns(&cols).unwrap();
	let encoded = encode_take_rows(&shape, &cols).unwrap().remove(0);
	let decoded = decode_take_rows(&shape, &[(RowNumber(7), encoded)]).unwrap();

	assert_eq!(created_at(&decoded).unwrap(), &[DateTime::from_nanos(1_000)]);
	assert_eq!(updated_at(&decoded).unwrap(), &[DateTime::from_nanos(2_000)]);
	assert_eq!(time(&decoded).unwrap(), &[DateTime::from_nanos(3_000)]);
	assert_eq!(row_numbers(&decoded).unwrap(), &[RowNumber(7)]);
	assert_eq!(user_views(&decoded).unwrap()[0].get_value(0), Value::Int32(7));
}

#[test]
fn a_row_without_a_time_round_trips_with_time_absent_and_both_stamps_present() {
	let cols = stamped_row(9, 4_000, 5_000, None);
	let shape = row_shape_from_columns(&cols).unwrap();
	let encoded = encode_take_rows(&shape, &cols).unwrap().remove(0);
	let decoded = decode_take_rows(&shape, &[(RowNumber(9), encoded)]).unwrap();

	assert!(
		system_column(&decoded, SystemColumn::Time).is_none(),
		"a source row with no #time must not gain one, got {:?}",
		time(&decoded)
	);
	assert_eq!(created_at(&decoded).unwrap(), &[DateTime::from_nanos(4_000)]);
	assert_eq!(updated_at(&decoded).unwrap(), &[DateTime::from_nanos(5_000)]);
}

#[test]
fn the_take_envelope_header_is_twenty_five_bytes_with_a_time_and_seventeen_without() {
	let timed = stamped_row(1, 1_000, 2_000, Some(3_000));
	let timeless = stamped_row(2, 1_000, 2_000, None);
	let timed_bytes = encode_take_rows(&row_shape_from_columns(&timed).unwrap(), &timed).unwrap().remove(0);
	let timeless_bytes =
		encode_take_rows(&row_shape_from_columns(&timeless).unwrap(), &timeless).unwrap().remove(0);

	assert_eq!(Envelope::try_view(EncodedPodRow::view(&timed_bytes)).unwrap().header_size(), 25);
	assert_eq!(Envelope::try_view(EncodedPodRow::view(&timeless_bytes)).unwrap().header_size(), 17);
}

#[test]
fn an_evicted_row_reaches_the_subscriber_with_its_stamps_intact() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut op = TakeOperator::new(None, OperatorId(1), 2);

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
	assert_eq!(
		column_values(pre, SystemColumn::CreatedAt.name()),
		vec![Value::DateTime(DateTime::from_nanos(1_000))]
	);
	assert_eq!(
		column_values(pre, SystemColumn::UpdatedAt.name()),
		vec![Value::DateTime(DateTime::from_nanos(1_000))]
	);
	assert_eq!(column_values(pre, SystemColumn::Time.name()), vec![Value::DateTime(DateTime::from_nanos(1_000))]);
}
