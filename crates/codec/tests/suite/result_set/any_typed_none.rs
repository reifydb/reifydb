// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::{decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};

use crate::result_set::common::result_set_of;

fn any_column_round_trip(values: Vec<Value>) -> Vec<Value> {
	let result_set = result_set_of(vec![("c", (FieldType::optional_any(), values))]);
	let bytes = encode_result_sets(&[result_set], &EncodeOptions::none()).expect("encode failed");
	let decoded = decode_result_sets(&bytes).expect("decode failed").remove(0);
	let column = decoded.layout.position("c").expect("column c");
	decoded.rows.iter().map(|row| decoded.layout.values(row)[column].clone()).collect()
}

#[test]
fn a_bare_typed_none_in_an_any_column_keeps_its_type_over_the_wire() {
	// An Any slot keeps a none's own inner type, so the wire must not flatten it to a plain none.
	let values = vec![Value::any(Value::Int32(1)), Value::none_of(ValueType::Int32), Value::none()];
	assert_eq!(any_column_round_trip(values.clone()), values);
}

#[test]
fn a_wrapped_typed_none_in_an_any_column_decodes_and_keeps_its_wrapper() {
	// A wrapped none is a defined Any cell, so the decoder must accept it and return it unchanged.
	let values = vec![Value::any(Value::Int32(1)), Value::any(Value::none_of(ValueType::Duration))];
	assert_eq!(any_column_round_trip(values.clone()), values);
}
