// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::json::NONE_MARKER;
use serde_json::{json, to_value};

use super::*;

fn option(inner: ValueType) -> TypeSpec {
	TypeSpec::optional(inner)
}

#[test]
fn a_present_value_carries_its_own_type_and_text() {
	let wire = value_to_wire(Value::Int32(5));
	assert_eq!(wire.r#type.0, TypeSpec::bare(ValueType::Int32));
	assert_eq!(wire.value, json!("5"));
}

#[test]
fn a_none_of_int32_is_an_option_of_int32_with_the_bare_marker() {
	let wire = value_to_wire(Value::none_of(ValueType::Int32));
	assert_eq!(wire.r#type.0, option(ValueType::Int32));
	assert_eq!(wire.value, json!(NONE_MARKER));
}

#[test]
fn a_parameter_serializes_the_type_as_the_descriptor_the_server_parses() {
	// The server reads a parameter type as a descriptor object, not as a bare name, so a
	// regression here silently breaks every parameterized statement this client sends.
	let wire = value_to_wire(Value::Int32(5));
	assert_eq!(to_value(&wire).unwrap(), json!({"type": {"id": "Int32"}, "value": "5"}));
}

#[test]
fn a_none_parameter_serializes_the_option_layer_as_a_descriptor() {
	let wire = value_to_wire(Value::none_of(ValueType::Int32));
	assert_eq!(
		to_value(&wire).unwrap(),
		json!({
			"type": {"id": "Option", "underlying": {"id": "Int32"}},
			"value": NONE_MARKER
		})
	);
}

#[test]
fn a_list_of_records_parameter_serializes_as_real_json_structure() {
	let region = vec![("id".to_string(), TypeSpec::bare(ValueType::Utf8))];
	let regions = Value::list(
		vec![
			Value::record(vec![("id".to_string(), Value::Utf8("us".to_string()))], region.clone()),
			Value::record(vec![("id".to_string(), Value::Utf8("eu".to_string()))], region.clone()),
		],
		TypeSpec::bare(ValueType::record(region)),
	);
	let wire = value_to_wire(regions);
	assert_eq!(
		to_value(&wire).unwrap(),
		json!({
			"type": {"id": "List", "underlying": {"id": "Record", "underlying": [{"name": "id", "type": {"id": "Utf8"}}]}},
			"value": [{"id": "us"}, {"id": "eu"}]
		})
	);
}
