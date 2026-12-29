// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::json::{fixture::result_sets_from_fixture_json, from::result_sets_from_json};
use reifydb_testing_core::rows::typed_columns;
use reifydb_value::value::value_type::ValueType;

fn fixture(ty: &str) -> String {
	format!(r#"[{{"columns":[{{"name":"val","type":{ty},"payload":["1"]}}]}}]"#)
}

#[test]
fn a_scalar_in_the_fixture_notation_reads_as_the_same_result_set_as_the_wire_notation() {
	let from_fixture = result_sets_from_fixture_json(&fixture(r#"{"value_type":"Int32","optional":false}"#))
		.expect("fixture notation must parse");
	let from_wire = result_sets_from_json(&fixture(r#"{"id":"Int32"}"#)).expect("wire notation must parse");
	assert_eq!(from_fixture, from_wire);
}

#[test]
fn an_option_in_the_fixture_notation_reads_as_the_same_result_set_as_the_wire_notation() {
	let from_fixture = result_sets_from_fixture_json(&fixture(r#"{"value_type":"Int32","optional":true}"#))
		.expect("fixture notation must parse");
	let from_wire = result_sets_from_json(&fixture(r#"{"id":"Option","underlying":{"id":"Int32"}}"#))
		.expect("wire notation must parse");
	assert_eq!(from_fixture, from_wire);
}

#[test]
fn the_fixture_notation_carries_the_option_layer_into_the_column_data() {
	// The notation is only a spelling: what it decodes to still has to be an optional column, or
	// the corpus would be pinning the wrong thing.
	let result_sets = result_sets_from_fixture_json(&fixture(r#"{"value_type":"Int32","optional":true}"#))
		.expect("fixture notation must parse");
	let (_, field_type, _) = typed_columns(&result_sets[0].layout, &result_sets[0].rows).remove(0);
	assert_eq!(field_type.value_type, ValueType::Int32);
	assert!(field_type.optional, "an optional type must decode into optional column data");
}

#[test]
fn the_fixture_reader_rejects_the_wire_descriptor() {
	// A reader that accepted both notations would let the corpus drift back onto the wire unnoticed.
	let err = result_sets_from_fixture_json(&fixture(r#"{"id":"Int32"}"#))
		.expect_err("the wire descriptor must not be readable as the fixture notation");
	assert!(err.to_string().contains("value_type"), "got: {err}");
}

#[test]
fn the_wire_reader_rejects_the_fixture_notation() {
	let err = result_sets_from_json(&fixture(r#"{"value_type":"Int32","optional":false}"#))
		.expect_err("the fixture notation must not be readable as the wire descriptor");
	assert!(err.to_string().contains("missing a string `id`"), "got: {err}");
}
