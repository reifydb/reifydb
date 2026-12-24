// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		flow::OperatorId,
	},
	state::timer::StateStore,
};
use reifydb_testing::engine::TestEngine;
use reifydb_value::value::value_type::ValueType;

use super::*;
use crate::{
	operator::{host::TxnHostContext, state::tests::scan_operator},
	transaction::{FlowTransaction, deferred::DeferredTransaction, tests::FlowTxn},
};

fn h(v: u128) -> Hash128 {
	Hash128(v)
}

fn rn(v: u64) -> RowNumber {
	RowNumber(v)
}

fn row(payload: u8) -> EncodedPodRow {
	EncodedPodRow::new(&[payload])
}

fn b<'a>(txn: &'a mut DeferredTransaction, operator: OperatorId) -> TxnHostContext<'a, DeferredTransaction> {
	TxnHostContext::new(txn, operator)
}

fn get_row(
	store: &Store,
	operator: OperatorId,
	txn: &mut DeferredTransaction,
	hash: &Hash128,
	row_number: RowNumber,
) -> Result<Option<EncodedBytes>, ValueError> {
	let group = store.group_of(hash);
	store.get_row_in(&mut b(txn, operator), group, row_number)
}

#[test]
fn put_row_then_rows_for_key_returns_inserted() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(1);
	let store = Store::new(JoinSide::Left, Vec::new());

	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(2), row(0x20))]).unwrap();
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xBBB)), rn(3), row(0x30))]).unwrap();

	let rows_a = store.rows_for_key(&mut b(&mut txn, operator), &h(0xAAA), None, 64).unwrap();
	assert_eq!(rows_a.len(), 2);
	assert_eq!(rows_a[0].0, rn(1));
	assert_eq!(rows_a[1].0, rn(2));

	let rows_b = store.rows_for_key(&mut b(&mut txn, operator), &h(0xBBB), None, 64).unwrap();
	assert_eq!(rows_b.len(), 1);
	assert_eq!(rows_b[0].0, rn(3));
}

#[test]
fn both_sides_of_one_join_key_share_a_group_without_sharing_rows() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(50);
	let left = Store::new(JoinSide::Left, Vec::new());
	let right = Store::new(JoinSide::Right, Vec::new());

	left.write_rows(&mut b(&mut txn, operator), vec![(left.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	right.write_rows(&mut b(&mut txn, operator), vec![(right.group_of(&h(0xAAA)), rn(1), row(0x20))]).unwrap();

	let left_row = get_row(&left, operator, &mut txn, &h(0xAAA), rn(1)).unwrap().expect("left row present");
	let right_row = get_row(&right, operator, &mut txn, &h(0xAAA), rn(1)).unwrap().expect("right row present");
	assert_eq!(left_row.as_slice(), &[0x10u8][..]);
	assert_eq!(right_row.as_slice(), &[0x20u8][..]);

	assert_eq!(
		left.group_of(&h(0xAAA)),
		right.group_of(&h(0xAAA)),
		"both sides must resolve the same key to one group id"
	);
}

#[test]
fn a_read_probe_writes_nothing() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(51);
	let store = Store::new(JoinSide::Left, Vec::new());

	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	let before = scan_operator(&mut txn, operator);

	assert!(get_row(&store, operator, &mut txn, &h(0xCCC), rn(1)).unwrap().is_none());
	assert!(store.rows_for_key(&mut b(&mut txn, operator), &h(0xCCC), None, 8).unwrap().is_empty());
	assert!(!store.contains_key(&mut b(&mut txn, operator), &h(0xCCC)).unwrap());
	assert_eq!(
		store.held_rows(&mut b(&mut txn, operator), &[(store.group_of(&h(0xCCC)), rn(1))]).unwrap(),
		vec![false]
	);

	let after = scan_operator(&mut txn, operator);
	assert_eq!(after.len(), before.len(), "no probe may leave a row behind");
}

#[test]
fn get_row_point_reads_exact_row_number_for_hash_at_the_highest_row_number() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(5);
	let store = Store::new(JoinSide::Right, Vec::new());

	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), RowNumber::MAX, row(0x20))])
		.unwrap();

	let slot = get_row(&store, operator, &mut txn, &h(0xAAA), RowNumber::MAX).unwrap();
	assert_eq!(slot.expect("slot present").as_slice(), &[0x20u8][..]);

	assert!(
		get_row(&store, operator, &mut txn, &h(0xAAA), rn(99)).unwrap().is_none(),
		"a row number that was never written must not resolve to any sibling row"
	);
	assert!(
		get_row(&store, operator, &mut txn, &h(0xBBB), RowNumber::MAX).unwrap().is_none(),
		"a different hash must not share the slot stored under another hash"
	);
}

#[test]
fn write_row_overwrites_the_row_already_held() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(2);
	let store = Store::new(JoinSide::Right, Vec::new());

	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x99))]).unwrap();

	let rows = store.rows_for_key(&mut b(&mut txn, operator), &h(0xAAA), None, 64).unwrap();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].1.as_slice(), &[0x99u8][..]);
}

#[test]
fn held_rows_answers_per_row_and_only_for_its_own_group() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(3);
	let store = Store::new(JoinSide::Left, Vec::new());

	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	let held = store
		.held_rows(
			&mut b(&mut txn, operator),
			&[
				(store.group_of(&h(0xAAA)), rn(2)),
				(store.group_of(&h(0xAAA)), rn(1)),
				(store.group_of(&h(0xBBB)), rn(1)),
			],
		)
		.unwrap();
	assert_eq!(held, vec![false, true, false]);
}

#[test]
fn remove_rows_returns_existence_and_contains_key_reports_empty() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(4);
	let store = Store::new(JoinSide::Left, Vec::new());

	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(2), row(0x20))]).unwrap();
	assert!(store.contains_key(&mut b(&mut txn, operator), &h(0xAAA)).unwrap());

	let group = store.group_of(&h(0xAAA));
	assert_eq!(store.remove_rows(&mut b(&mut txn, operator), group, &[rn(1)]).unwrap(), vec![true]);
	assert!(store.contains_key(&mut b(&mut txn, operator), &h(0xAAA)).unwrap());

	assert_eq!(store.remove_rows(&mut b(&mut txn, operator), group, &[rn(2)]).unwrap(), vec![true]);
	assert!(!store.contains_key(&mut b(&mut txn, operator), &h(0xAAA)).unwrap());

	assert_eq!(store.remove_rows(&mut b(&mut txn, operator), group, &[rn(99)]).unwrap(), vec![false]);
}

#[test]
fn removing_an_absent_row_is_invisible_to_every_reader() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(46);
	let store = Store::new(JoinSide::Left, Vec::new());
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(3), row(0x30))]).unwrap();
	let group = store.group_of(&h(0xAAA));

	store.remove_row_in(&mut b(&mut txn, operator), group, from_ref(&rn(2))).unwrap();
	store.remove_row_in(&mut b(&mut txn, operator), group, from_ref(&rn(2))).unwrap();

	assert!(store.get_row_in(&mut b(&mut txn, operator), group, rn(2)).unwrap().is_none());
	assert!(store.contains_key(&mut b(&mut txn, operator), &h(0xAAA)).unwrap(), "the key still holds two rows");
	let rows = store.rows_for_key(&mut b(&mut txn, operator), &h(0xAAA), None, 64).unwrap();
	assert_eq!(
		rows.iter().map(|(rn, _)| *rn).collect::<Vec<_>>(),
		vec![rn(1), rn(3)],
		"a tombstone for a row that was never stored must not surface in the key's scan"
	);

	store.remove_row_in(&mut b(&mut txn, operator), group, from_ref(&rn(1))).unwrap();
	let rows = store.rows_for_key(&mut b(&mut txn, operator), &h(0xAAA), None, 64).unwrap();
	assert_eq!(
		rows.iter().map(|(rn, _)| *rn).collect::<Vec<_>>(),
		vec![rn(3)],
		"a blind remove of a row that is there must still delete exactly that row"
	);
}

#[test]
fn one_operator_numbering_a_shape_does_not_stand_in_for_another_operators_write() {
	// a number cached for one operator but never written under another leaves the second decoding against nothing
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let first = OperatorId(60);
	let second = OperatorId(61);
	let store = Store::new(JoinSide::Left, Vec::new());

	let shape = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Int32)]);
	store.shape_number(&mut b(&mut txn, first), &shape).unwrap();
	let number = store.shape_number(&mut b(&mut txn, second), &shape).unwrap();

	let key = store.shape_key(number);
	assert!(b(&mut txn, second).state_get(from_ref(&key)).unwrap().pop().flatten().is_some());
}

#[test]
fn rows_for_key_pages_with_resume_cursor() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(30);
	let store = Store::new(JoinSide::Left, Vec::new());

	for i in 1..=4u64 {
		store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(i), row(i as u8))])
			.unwrap();
	}

	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xBBB)), rn(99), row(0xFF))]).unwrap();

	let page1 = store.rows_for_key(&mut b(&mut txn, operator), &h(0xAAA), None, 2).unwrap();
	assert_eq!(page1.iter().map(|(rn, _)| *rn).collect::<Vec<_>>(), vec![rn(1), rn(2)]);

	let after = page1.last().unwrap().0;
	let page2 = store.rows_for_key(&mut b(&mut txn, operator), &h(0xAAA), Some(&after), 2).unwrap();
	assert_eq!(page2.iter().map(|(rn, _)| *rn).collect::<Vec<_>>(), vec![rn(3), rn(4)]);

	let after = page2.last().unwrap().0;
	let page3 = store.rows_for_key(&mut b(&mut txn, operator), &h(0xAAA), Some(&after), 2).unwrap();
	assert!(page3.is_empty(), "scan must end exactly at the key's last row");
}

#[test]
fn rows_for_key_stitches_full_and_partial_blocks_without_loss() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(31);
	let store = Store::new(JoinSide::Right, Vec::new());

	let block_size = txn.catalog().get_config_uint64(ConfigKey::FlowJoinProbeBlockSize);
	let total = block_size + 3;
	for i in 1..=total {
		store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xCCC)), rn(i), row(0x01))])
			.unwrap();
	}

	let mut got: Vec<u64> = Vec::new();
	let mut after: Option<RowNumber> = None;
	while got.len() <= total as usize {
		let block = store
			.rows_for_key(&mut b(&mut txn, operator), &h(0xCCC), after.as_ref(), block_size as usize)
			.unwrap();
		if block.is_empty() {
			break;
		}
		after = Some(block.last().unwrap().0);
		got.extend(block.iter().map(|(rn, _)| rn.0));
	}
	let expected: Vec<u64> = (1..=total).collect();
	assert_eq!(got, expected, "every match exactly once, in row-number order, across the block boundary");
}

#[test]
fn an_absent_key_reports_absent_on_every_read_path() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(40);
	let store = Store::new(JoinSide::Right, Vec::new());
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();

	assert!(!store.contains_key(&mut b(&mut txn, operator), &h(0xBBB)).unwrap());
	assert!(store.rows_for_key(&mut b(&mut txn, operator), &h(0xBBB), None, 8).unwrap().is_empty());
	assert!(get_row(&store, operator, &mut txn, &h(0xBBB), RowNumber::MAX).unwrap().is_none());
	assert_eq!(
		store.held_rows(&mut b(&mut txn, operator), &[(store.group_of(&h(0xBBB)), rn(1))]).unwrap(),
		vec![false]
	);
	assert_eq!(
		store.remove_rows(&mut b(&mut txn, operator), store.group_of(&h(0xBBB)), &[rn(1)]).unwrap(),
		vec![false]
	);
}

#[test]
fn a_key_stays_present_until_its_last_row_is_removed() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(41);
	let store = Store::new(JoinSide::Left, Vec::new());
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();
	store.write_rows(&mut b(&mut txn, operator), vec![(store.group_of(&h(0xAAA)), rn(2), row(0x20))]).unwrap();

	let group = store.group_of(&h(0xAAA));
	assert_eq!(store.remove_rows(&mut b(&mut txn, operator), group, &[rn(1)]).unwrap(), vec![true]);
	assert!(store.contains_key(&mut b(&mut txn, operator), &h(0xAAA)).unwrap(), "one row remains");

	assert_eq!(store.remove_rows(&mut b(&mut txn, operator), group, &[rn(2)]).unwrap(), vec![true]);
	assert!(!store.contains_key(&mut b(&mut txn, operator), &h(0xAAA)).unwrap());
}

#[test]
fn a_cold_store_reports_presence_from_persisted_state() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(45);
	let writer = Store::new(JoinSide::Right, Vec::new());
	writer.write_rows(&mut b(&mut txn, operator), vec![(writer.group_of(&h(0xAAA)), rn(1), row(0x10))]).unwrap();

	let restarted = Store::new(JoinSide::Right, Vec::new());
	assert!(
		restarted.contains_key(&mut b(&mut txn, operator), &h(0xAAA)).unwrap(),
		"a persisted key must survive a cold store as present"
	);
	assert!(!restarted.contains_key(&mut b(&mut txn, operator), &h(0xBBB)).unwrap());
}

#[test]
fn two_shapes_on_one_side_never_share_a_shape_number() {
	// a shared number decodes one shape's rows with the other's layout
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(70);
	let store = Store::new(JoinSide::Left, Vec::new());
	let narrow = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Int32)]);
	let wide = RowShape::new(
		RowFamily::Pod,
		vec![RowShapeField::of("f0", ValueType::Int32), RowShapeField::of("f1", ValueType::Utf8)],
	);

	let narrow_number = store.shape_number(&mut b(&mut txn, operator), &narrow).unwrap();
	let wide_number = store.shape_number(&mut b(&mut txn, operator), &wide).unwrap();

	assert_ne!(narrow_number, wide_number);
	assert_eq!(store.shape_of_number(&mut b(&mut txn, operator), narrow_number).unwrap(), Some(narrow));
	assert_eq!(store.shape_of_number(&mut b(&mut txn, operator), wide_number).unwrap(), Some(wide));
}

#[test]
fn shapes_differing_only_in_optionality_get_distinct_numbers() {
	// the defined bit layout differs, so a shared number would misread none cells
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(71);
	let store = Store::new(JoinSide::Right, Vec::new());
	let bare = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Int32)]);
	let optional = RowShape::new(RowFamily::Pod, vec![RowShapeField::optional_of("f0", ValueType::Int32)]);

	let bare_number = store.shape_number(&mut b(&mut txn, operator), &bare).unwrap();
	let optional_number = store.shape_number(&mut b(&mut txn, operator), &optional).unwrap();

	assert_ne!(bare_number, optional_number);
}

#[test]
fn the_same_shape_twice_keeps_one_number() {
	// a fresh number per batch would grow state per batch and split one shape into many decode runs
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(72);
	let store = Store::new(JoinSide::Left, Vec::new());
	let shape = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Int32)]);
	let equal = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Int32)]);

	let first = store.shape_number(&mut b(&mut txn, operator), &shape).unwrap();
	let again = store.shape_number(&mut b(&mut txn, operator), &equal).unwrap();

	assert_eq!(first, again);
}

#[test]
fn a_shape_number_survives_a_cold_store() {
	// a restart starts with no cache, so stored rows must still resolve their number from state alone
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(73);
	let narrow = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Int32)]);
	let wide = RowShape::new(
		RowFamily::Pod,
		vec![RowShapeField::of("f0", ValueType::Int32), RowShapeField::of("f1", ValueType::Utf8)],
	);
	let writer = Store::new(JoinSide::Right, Vec::new());
	let narrow_number = writer.shape_number(&mut b(&mut txn, operator), &narrow).unwrap();
	let wide_number = writer.shape_number(&mut b(&mut txn, operator), &wide).unwrap();

	let reader = Store::new(JoinSide::Right, Vec::new());

	assert_eq!(reader.shape_of_number(&mut b(&mut txn, operator), wide_number).unwrap(), Some(wide.clone()));
	assert_eq!(reader.shape_number(&mut b(&mut txn, operator), &narrow).unwrap(), narrow_number);
	assert_eq!(reader.shape_number(&mut b(&mut txn, operator), &wide).unwrap(), wide_number);
}

#[test]
fn a_cold_store_never_reissues_a_taken_number_to_a_new_shape() {
	// a reissued number aliases a new shape onto rows still stored under the old one
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(74);
	let first = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Int32)]);
	let second = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Utf8)]);
	let writer = Store::new(JoinSide::Left, Vec::new());
	let first_number = writer.shape_number(&mut b(&mut txn, operator), &first).unwrap();

	let reader = Store::new(JoinSide::Left, Vec::new());
	let second_number = reader.shape_number(&mut b(&mut txn, operator), &second).unwrap();

	assert_ne!(first_number, second_number);
	assert_eq!(reader.shape_of_number(&mut b(&mut txn, operator), first_number).unwrap(), Some(first));
}

#[test]
fn a_shape_number_is_scoped_to_its_side() {
	// one side resolving the other side's number decodes right rows with a left layout
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(75);
	let left = Store::new(JoinSide::Left, Vec::new());
	let right = Store::new(JoinSide::Right, Vec::new());
	let shape = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("l", ValueType::Int32)]);

	let left_number = left.shape_number(&mut b(&mut txn, operator), &shape).unwrap();

	assert_eq!(right.shape_of_number(&mut b(&mut txn, operator), left_number).unwrap(), None);
	assert_eq!(left.shape_of_number(&mut b(&mut txn, operator), left_number).unwrap(), Some(shape));
}

#[test]
fn a_shape_number_is_scoped_to_its_operator() {
	// a number visible across operators lets one join decode another join's rows
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let store = Store::new(JoinSide::Left, Vec::new());
	let shape = RowShape::new(RowFamily::Pod, vec![RowShapeField::of("f0", ValueType::Int32)]);

	let number = store.shape_number(&mut b(&mut txn, OperatorId(76)), &shape).unwrap();

	assert_eq!(store.shape_of_number(&mut b(&mut txn, OperatorId(77)), number).unwrap(), None);
}

#[test]
fn an_unknown_shape_number_resolves_to_none() {
	// a missing number must surface, never fall back to some other stored shape
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let operator = OperatorId(78);
	let store = Store::new(JoinSide::Right, Vec::new());

	assert_eq!(store.shape_of_number(&mut b(&mut txn, operator), OperatorShapeNumber(9)).unwrap(), None);
}
