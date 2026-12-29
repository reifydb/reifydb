// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{panic::catch_unwind, sync::Arc};

use reifydb_codec::{
	result_set::{
		ResultSet, decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions, rows::Rows,
	},
	row::{layout::RowLayout, view::Row},
	wire::RawChangePayload,
};
use reifydb_value::value::{Value, change_op::ChangeOp, value_type::ValueType};
use smallvec::{SmallVec, smallvec};

fn result_set(op: Option<ChangeOp>) -> ResultSet {
	ResultSet {
		layout: Arc::new(RowLayout::overlay([("a".to_string(), ValueType::Int32.into())]).unwrap()),
		rows: Rows::new(vec![Row::new(SmallVec::new(), smallvec![Value::Int32(7)])]),
		op,
	}
}

fn encode(op: Option<ChangeOp>) -> Vec<u8> {
	encode_result_sets(&[result_set(op)], &EncodeOptions::default()).unwrap()
}

#[test]
fn an_unknown_rbcf_result_set_op_is_a_decode_error_not_an_absent_op() {
	// An absent op reads as a query result set, so an unknown op byte must not silently drop the change kind.
	let without_op = encode(None);
	let mut bytes = encode(Some(ChangeOp::Insert));
	let op_at: Vec<usize> = (0..bytes.len()).filter(|at| bytes[*at] != without_op[*at]).collect();
	assert_eq!(op_at.len(), 1, "the op must live in exactly one header byte");
	bytes[op_at[0]] = 9;

	let result = decode_result_sets(&bytes).map(|result_sets| result_sets[0].op);

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn a_corrupt_raw_change_payload_is_not_read_as_zero_result_sets() {
	// An empty change is a valid delivery, so bytes that fail to decode must never look like one.
	let mut bytes = encode(Some(ChangeOp::Insert));
	bytes.truncate(bytes.len() / 2);
	assert!(
		decode_result_sets(&bytes).is_err(),
		"the truncated payload must be undecodable for this test to mean anything"
	);

	let result = catch_unwind(|| RawChangePayload::Rbcf(bytes).into_result_sets().map(|f| f.len()));

	assert!(!matches!(result, Ok(Ok(0))), "a corrupt change payload decoded as zero result sets");
}
