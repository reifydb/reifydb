// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::UInt64Array;
use arrow_schema::FieldRef;
use reifydb_codec::row::{bytes::EncodedBytes, envelope::Envelope};
use reifydb_core::{interface::catalog::flow::OperatorId, value::column::factory::int32};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::{
	Value,
	system_columns::{created_at, system_column, updated_at, with_system_column},
};

use super::*;
use crate::{
	operator::{
		host::TxnHostContext,
		join::strategy::hash::decode::{columns_from_block, decode_run},
	},
	transaction::{FlowTransaction, deferred::DeferredTransaction, tests::FlowTxn},
};

fn h(v: u128) -> Hash128 {
	Hash128(v)
}

fn host(txn: &mut DeferredTransaction, operator: OperatorId) -> TxnHostContext<'_, DeferredTransaction> {
	TxnHostContext::new(txn, operator)
}

fn columns_with_fields(fields: &[(&str, i32)], row_number: u64) -> RecordBatch {
	let cols: Vec<(FieldRef, ArrayRef)> = fields.iter().map(|(name, value)| int32(name, [*value])).collect();
	with_system_column(
		batch(cols).unwrap(),
		SystemColumn::RowNumbers,
		Arc::new(UInt64Array::from(vec![row_number])),
	)
	.unwrap()
}

fn columns_with_time(fields: &[(&str, i32)], row_number: u64, time: Option<DateTime>) -> RecordBatch {
	let columns = columns_with_fields(fields, row_number);
	match time {
		Some(time) => {
			with_system_column(columns, SystemColumn::Time, Arc::new(datetime_array([time]))).unwrap()
		}
		None => columns,
	}
}

#[test]
fn a_timeless_join_row_pays_for_one_instant_and_decodes_it_into_both_stamps() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(72);
	let store = Store::new(JoinSide::Right);

	let batch_time = DateTime::from_nanos(1_700_000_000_000_000_000);
	let columns = columns_with_time(&[("mint", 7)], 1, None);
	let shape = build_shape(&mut host(&mut txn, operator), &columns).unwrap();

	let row = JoinRows::new(&columns, JoinSide::Right, batch_time)
		.encoded(&mut host(&mut txn, operator), &store)
		.unwrap()
		.row(0)
		.clone();
	let envelope = Envelope::try_view(&row).unwrap();
	assert_eq!(envelope.header_size(), 17, "flags byte plus a fingerprint plus exactly one instant");
	assert_eq!(envelope.fingerprint(), Some(shape.fingerprint()));
	assert_eq!(envelope.created_at(), Some(batch_time));
	assert_eq!(envelope.time(), None);
	assert_eq!(envelope.updated_at(), None, "a second stamp would widen every buffered row by 8 bytes");

	let decoded = decode_run(
		&mut host(&mut txn, operator),
		&store,
		shape.fingerprint(),
		&[RowNumber(1)],
		&[row.into_bytes()],
	)
	.unwrap();
	assert_eq!(created_at(&decoded).unwrap(), &[batch_time][..]);
	assert_eq!(
		updated_at(&decoded).unwrap(),
		&[batch_time][..],
		"both stamps are synthesized from the one stored instant"
	);
	assert!(
		system_column(&decoded, SystemColumn::Time).is_none(),
		"a row that carried no #time must not gain one on the way back"
	);
	assert_eq!(column_view(&decoded, "mint").unwrap().unwrap().get_value(0), Value::Int32(7));
}

#[test]
fn a_timed_join_row_stores_its_time_in_the_single_instant_slot_and_still_pays_seventeen_bytes() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(73);
	let store = Store::new(JoinSide::Right);

	let batch_time = DateTime::from_nanos(1_700_000_000_000_000_000);
	let event = DateTime::from_nanos(1_600_000_000_000_000_000);
	let columns = columns_with_time(&[("mint", 9)], 2, Some(event));
	let shape = build_shape(&mut host(&mut txn, operator), &columns).unwrap();

	let row = JoinRows::new(&columns, JoinSide::Right, batch_time)
		.encoded(&mut host(&mut txn, operator), &store)
		.unwrap()
		.row(0)
		.clone();
	let envelope = Envelope::try_view(&row).unwrap();
	assert_eq!(envelope.header_size(), 17, "a timed row must cost the same as a timeless one");
	assert_eq!(envelope.fingerprint(), Some(shape.fingerprint()));
	assert_eq!(envelope.time(), Some(event));
	assert_eq!(envelope.created_at(), None, "the write stamp is dropped, never stored beside the time");
	assert_eq!(envelope.updated_at(), None);

	let decoded = decode_run(
		&mut host(&mut txn, operator),
		&store,
		shape.fingerprint(),
		&[RowNumber(2)],
		&[row.into_bytes()],
	)
	.unwrap();
	assert_eq!(created_at(&decoded).unwrap(), &[event][..]);
	assert_eq!(updated_at(&decoded).unwrap(), &[event][..]);
	assert_eq!(row_times(&decoded).unwrap(), vec![Some(event)]);
}

#[test]
fn a_run_mixing_timed_and_timeless_rows_gives_every_row_its_own_time_slot() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(74);
	let store = Store::new(JoinSide::Right);

	let batch_time = DateTime::from_nanos(1_700_000_000_000_000_000);
	let event = DateTime::from_nanos(1_600_000_000_000_000_000);
	let first = columns_with_time(&[("mint", 1)], 1, None);
	let second = columns_with_time(&[("mint", 2)], 2, Some(event));
	let third = columns_with_time(&[("mint", 3)], 3, None);
	let shape = build_shape(&mut host(&mut txn, operator), &first).unwrap();
	store.set_row_shape(&mut host(&mut txn, operator), &shape).unwrap();

	let rows: Vec<EncodedBytes> = [&first, &second, &third]
		.into_iter()
		.map(|columns| {
			JoinRows::new(columns, JoinSide::Right, batch_time)
				.encoded(&mut host(&mut txn, operator), &store)
				.unwrap()
				.row(0)
				.clone()
				.into_bytes()
		})
		.collect();

	let decoded = decode_run(
		&mut host(&mut txn, operator),
		&store,
		shape.fingerprint(),
		&[RowNumber(1), RowNumber(2), RowNumber(3)],
		&rows,
	)
	.unwrap();
	assert_eq!(created_at(&decoded).unwrap(), &[batch_time, event, batch_time][..]);
	assert_eq!(updated_at(&decoded).unwrap(), &[batch_time, event, batch_time][..]);
	assert_eq!(
		row_times(&decoded).unwrap(),
		vec![None, Some(event), None],
		"only the row that carried a #time may appear here"
	);
}

#[test]
fn columns_from_block_reads_a_second_key_whose_shape_differs_from_the_first() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(70);
	let store = Store::new(JoinSide::Right);
	let batch_time = txn.batch_time();

	let key_a = h(0xA);
	let resolved = columns_with_fields(&[("mint", 1), ("decimals", 8)], 1);
	add_to_state_entry_batch(
		&mut host(&mut txn, operator),
		&store,
		&key_a,
		&mut JoinRows::new(&resolved, JoinSide::Right, batch_time),
		&[0],
	)
	.unwrap();

	let key_b = h(0xB);
	let freshly_discovered = columns_with_fields(&[("mint", 2), ("decimals", 6), ("bump", 255)], 2);
	add_to_state_entry_batch(
		&mut host(&mut txn, operator),
		&store,
		&key_b,
		&mut JoinRows::new(&freshly_discovered, JoinSide::Right, batch_time),
		&[0],
	)
	.unwrap();

	let block_b = store.rows_for_key(&mut host(&mut txn, operator), &key_b, None, 10).unwrap();
	assert_eq!(block_b.len(), 1);
	let read_back = columns_from_block(&mut host(&mut txn, operator), &store, block_b)
		.expect("row shape for key B must be found");
	assert_eq!(read_back.num_rows(), 1);
	assert_eq!(user_columns(&read_back).count(), 3, "key B's own 3-field shape must be the one used to decode it");
}

#[test]
fn columns_from_block_decodes_each_row_with_its_own_shape_when_one_key_spans_two_shapes() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(71);
	let store = Store::new(JoinSide::Right);
	let key = h(0xC);
	let batch_time = txn.batch_time();

	let row1 = columns_with_fields(&[("mint", 111), ("flag", 1)], 1);
	add_to_state_entry_batch(
		&mut host(&mut txn, operator),
		&store,
		&key,
		&mut JoinRows::new(&row1, JoinSide::Right, batch_time),
		&[0],
	)
	.unwrap();

	let row2 = columns_with_fields(&[("flag", 999), ("mint", 222)], 2);
	add_to_state_entry_batch(
		&mut host(&mut txn, operator),
		&store,
		&key,
		&mut JoinRows::new(&row2, JoinSide::Right, batch_time),
		&[0],
	)
	.unwrap();

	let block = store.rows_for_key(&mut host(&mut txn, operator), &key, None, 10).unwrap();
	assert_eq!(block.len(), 2);
	let read_back = columns_from_block(&mut host(&mut txn, operator), &store, block).unwrap();

	let mint = column_view(&read_back, "mint").unwrap().unwrap();
	let flag = column_view(&read_back, "flag").unwrap().unwrap();
	assert_eq!(mint.get_value(0), Value::Int32(111));
	assert_eq!(flag.get_value(0), Value::Int32(1));
	assert_eq!(
		mint.get_value(1),
		Value::Int32(222),
		"row 2's real mint value must be reported under the mint column"
	);
	assert_eq!(
		flag.get_value(1),
		Value::Int32(999),
		"row 2's real flag value must be reported under the flag column, not swapped with mint"
	);
}
