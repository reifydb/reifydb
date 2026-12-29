// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	json::{from::result_sets_from_json, to::convert_result_sets},
	result_set::{ResultSet, decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions},
};
use reifydb_testing_core::rows::row_values;
use reifydb_value::value::{
	Value, change_op::ChangeOp, row_number::RowNumber, system_columns::SystemColumn, value_type::ValueType,
};
use serde_json::to_string;

use crate::result_set::common::{columns, data, result_set_of, with_system};

fn result_set_with_op(op: Option<ChangeOp>) -> ResultSet {
	let user = result_set_of(vec![("id", data(ValueType::Int32, [Value::Int32(7)]))]);
	let mut result_set = with_system(user, SystemColumn::RowNumbers, vec![Value::Uint64(42)]);
	result_set.op = op;
	result_set
}

#[test]
fn rbcf_carries_every_op_in_the_reserved_header_byte() {
	// The op lives in a byte the result set header already reserved, so it must survive without a
	// version bump and without changing the header size.
	for op in [ChangeOp::Insert, ChangeOp::Update, ChangeOp::Remove] {
		let encoded =
			encode_result_sets(&[result_set_with_op(Some(op))], &EncodeOptions::default()).expect("encode");
		let decoded = decode_result_sets(&encoded).expect("decode");
		assert_eq!(decoded[0].op, Some(op));
		assert_eq!(row_numbers(&decoded[0]), &[RowNumber::new(42)]);
	}
}

#[test]
fn an_absent_op_decodes_as_absent_not_as_insert() {
	// A plain query result has no op at all. Decoding the zero byte as Insert would make every
	// query response look like a change notification.
	let encoded = encode_result_sets(&[result_set_with_op(None)], &EncodeOptions::default()).expect("encode");
	let decoded = decode_result_sets(&encoded).expect("decode");
	assert_eq!(decoded[0].op, None);
}

#[test]
fn the_op_never_becomes_a_column() {
	// Moving the op out of band is what makes a user column named `_op` safe; if the op ever came
	// back as a column the original collision would return.
	let encoded = encode_result_sets(&[result_set_with_op(Some(ChangeOp::Remove))], &EncodeOptions::default())
		.expect("encode");
	let decoded = decode_result_sets(&encoded).expect("decode");
	let columns = columns(&decoded[0]);
	let names: Vec<&str> = columns.iter().map(|(name, _)| name.as_str()).collect();
	assert_eq!(names, ["id", "#rownum"]);
}

#[test]
fn the_json_results_format_round_trips_the_op() {
	// The results format is a separate encoder from RBCF; both must report the same op or two
	// clients on the same subscription would disagree about what happened to the row.
	for op in [ChangeOp::Insert, ChangeOp::Update, ChangeOp::Remove] {
		let response = convert_result_sets(&[result_set_with_op(Some(op))]).unwrap();
		assert_eq!(response[0].op, Some(ChangeOp::as_u8(op)));

		let back = result_sets_from_json(&to_string(&response).unwrap()).expect("decode");
		assert_eq!(back[0].op, Some(op));
		assert_eq!(row_numbers(&back[0]), &[RowNumber::new(42)]);
	}
}

#[test]
fn the_json_results_format_omits_an_absent_op() {
	// A query response must not gain an `op` key just because change notifications carry one.
	let response = convert_result_sets(&[result_set_with_op(None)]).unwrap();
	assert_eq!(response[0].op, None);
	assert!(!to_string(&response).unwrap().contains("\"op\""));
}

fn row_numbers(result_set: &ResultSet) -> Vec<RowNumber> {
	row_values(&result_set.layout, &result_set.rows, SystemColumn::RowNumbers.name())
		.into_iter()
		.map(|value| match value {
			Value::Uint64(row_number) => RowNumber::new(row_number),
			other => panic!("a row number column holds {other:?}"),
		})
		.collect()
}
