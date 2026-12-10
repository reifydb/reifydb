// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, envelope::Envelope, layout::RowLayout, view::Row};
use reifydb_core::interface::catalog::flow::OperatorId;
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType},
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

fn side(batch: (RowLayout, Vec<Row>)) -> SideRows {
	let (layout, rows) = batch;
	SideRows::new(&layout, rows.into()).unwrap()
}

fn column_of(rows: &SideRows, name: &str) -> Option<Vec<Value>> {
	let layout = rows_layout(rows.layout(), rows.rows()).unwrap();
	let column = layout.columns().iter().find(|column| column.name == name)?;
	Some(rows.rows().iter().map(|row| row.value(column.slot)).collect())
}

fn stamps(at: &[DateTime]) -> Option<Vec<Value>> {
	Some(at.iter().map(|at| Value::DateTime(*at)).collect())
}

fn batch_with_fields(fields: &[(&str, i32)], row_number: u64, time: Option<DateTime>) -> (RowLayout, Vec<Row>) {
	let typed = FieldType::from;
	let mut columns: Vec<(String, FieldType)> =
		fields.iter().map(|(name, _)| (name.to_string(), typed(ValueType::Int32))).collect();
	let mut values: Vec<Value> = fields.iter().map(|(_, value)| Value::Int32(*value)).collect();
	columns.push((SystemColumn::RowNumbers.name().to_string(), typed(ValueType::Uint64)));
	values.push(Value::Uint64(row_number));
	if let Some(time) = time {
		columns.push((SystemColumn::Time.name().to_string(), typed(ValueType::DateTime)));
		values.push(Value::DateTime(time));
	}
	(RowLayout::overlay(columns).unwrap(), vec![Row::new(Default::default(), values.into())])
}

fn columns_with_fields(fields: &[(&str, i32)], row_number: u64) -> SideRows {
	side(batch_with_fields(fields, row_number, None))
}

fn columns_with_time(fields: &[(&str, i32)], row_number: u64, time: Option<DateTime>) -> SideRows {
	side(batch_with_fields(fields, row_number, time))
}

#[test]
fn a_timeless_join_row_pays_for_one_instant_and_decodes_it_into_both_stamps() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(72);
	let store = Store::new(JoinSide::Right, Vec::new());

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
	assert_eq!(column_of(&decoded, SystemColumn::CreatedAt.name()), stamps(&[batch_time]));
	assert_eq!(
		column_of(&decoded, SystemColumn::UpdatedAt.name()),
		stamps(&[batch_time]),
		"both stamps are synthesized from the one stored instant"
	);
	assert!(
		column_of(&decoded, SystemColumn::Time.name()).is_none(),
		"a row that carried no #time must not gain one on the way back"
	);
	assert_eq!(column_of(&decoded, "mint").unwrap()[0], Value::Int32(7));
}

#[test]
fn a_timeless_fresh_right_row_is_stamped_with_the_same_instant_its_stored_copy_decodes_to() {
	// The latest pick ranks fresh and stored rows together, so a fresh stamp that differs from the stored one ranks
	// them on two clocks.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(74);
	let store = Store::new(JoinSide::Right, Vec::new());

	let batch_time = DateTime::from_nanos(1_700_000_000_000_000_000);
	let columns = columns_with_time(&[("mint", 7)], 1, None);
	let shape = build_shape(&mut host(&mut txn, operator), &columns).unwrap();
	let mut rows = JoinRows::new(&columns, JoinSide::Right, batch_time);

	let fresh = rows.stored_right_columns(&[0]).unwrap();
	let row = rows.encoded(&mut host(&mut txn, operator), &store).unwrap().row(0).clone();
	let stored = decode_run(
		&mut host(&mut txn, operator),
		&store,
		shape.fingerprint(),
		&[RowNumber(1)],
		&[row.into_bytes()],
	)
	.unwrap();

	assert_eq!(column_of(&fresh, SystemColumn::CreatedAt.name()), stamps(&[batch_time]));
	assert_eq!(column_of(&fresh, SystemColumn::UpdatedAt.name()), stamps(&[batch_time]));
	assert_eq!(
		column_of(&fresh, SystemColumn::CreatedAt.name()),
		column_of(&stored, SystemColumn::CreatedAt.name()),
		"a fresh row and its stored copy must rank on one clock"
	);
}

#[test]
fn a_timed_join_row_stores_its_time_in_the_single_instant_slot_and_still_pays_seventeen_bytes() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(73);
	let store = Store::new(JoinSide::Right, Vec::new());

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
	assert_eq!(column_of(&decoded, SystemColumn::CreatedAt.name()), stamps(&[event]));
	assert_eq!(column_of(&decoded, SystemColumn::UpdatedAt.name()), stamps(&[event]));
	assert_eq!(decoded.times(), vec![Some(event)]);
}

#[test]
fn a_run_mixing_timed_and_timeless_rows_gives_every_row_its_own_time_slot() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(74);
	let store = Store::new(JoinSide::Right, Vec::new());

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
	assert_eq!(column_of(&decoded, SystemColumn::CreatedAt.name()), stamps(&[batch_time, event, batch_time]));
	assert_eq!(column_of(&decoded, SystemColumn::UpdatedAt.name()), stamps(&[batch_time, event, batch_time]));
	assert_eq!(decoded.times(), vec![None, Some(event), None], "only the row that carried a #time may appear here");
}

#[test]
fn columns_from_block_reads_a_second_key_whose_shape_differs_from_the_first() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(70);
	let store = Store::new(JoinSide::Right, Vec::new());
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
	assert_eq!(
		read_back.layout().user_columns().count(),
		3,
		"key B's own 3-field shape must be the one used to decode it"
	);
}

#[test]
fn columns_from_block_decodes_each_row_with_its_own_shape_when_one_key_spans_two_shapes() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(71);
	let store = Store::new(JoinSide::Right, Vec::new());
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

	let mint = column_of(&read_back, "mint").unwrap();
	let flag = column_of(&read_back, "flag").unwrap();
	assert_eq!(mint[0], Value::Int32(111));
	assert_eq!(flag[0], Value::Int32(1));
	assert_eq!(mint[1], Value::Int32(222), "row 2's real mint value must be reported under the mint column");
	assert_eq!(
		flag[1],
		Value::Int32(999),
		"row 2's real flag value must be reported under the flag column, not swapped with mint"
	);
}
