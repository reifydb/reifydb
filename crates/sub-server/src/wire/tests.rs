// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::json::{NONE_MARKER, none_marker};
use reifydb_value::value::value_type::ValueType;
use serde_json::from_str;

use super::*;

fn ordinal(json: &str) -> Result<Params, String> {
	from_str::<WireParams>(json).expect("wire params should deserialise").into_params()
}

fn named(json: &str) -> Result<Params, String> {
	from_str::<WireParams>(json).expect("wire params should deserialise").into_params()
}

fn option(inner: ValueType) -> ValueType {
	ValueType::Option(Box::new(inner))
}

fn option_option_int32(value: &str) -> String {
	format!(
		r#"{{"type":{{"id":"Option","underlying":{{"id":"Option","underlying":{{"id":"Int32"}}}}}},"value":"{value}"}}"#
	)
}

#[test]
fn a_none_under_one_some_layer_of_option_option_int32_is_a_none_of_int32() {
	let params = ordinal(&format!("[{}]", option_option_int32(&none_marker(1)))).unwrap();
	assert_eq!(params.get_ordinal(0), Some(&Value::none_of(ValueType::Int32)));

	let params = named(&format!(r#"{{"v":{}}}"#, option_option_int32(&none_marker(1)))).unwrap();
	assert_eq!(params.get_named("v"), Some(&Value::none_of(ValueType::Int32)));
}

#[test]
fn a_bare_marker_on_option_option_int32_is_a_none_of_option_int32() {
	let params = ordinal(&format!("[{}]", option_option_int32(NONE_MARKER))).unwrap();
	assert_eq!(params.get_ordinal(0), Some(&Value::none_of(option(ValueType::Int32))));

	let params = named(&format!(r#"{{"v":{}}}"#, option_option_int32(NONE_MARKER))).unwrap();
	assert_eq!(params.get_named("v"), Some(&Value::none_of(option(ValueType::Int32))));
}

#[test]
fn a_present_value_on_option_option_int32_is_the_base_value() {
	let params = ordinal(&format!("[{}]", option_option_int32("5"))).unwrap();
	assert_eq!(params.get_ordinal(0), Some(&Value::Int32(5)));

	let params = named(&format!(r#"{{"v":{}}}"#, option_option_int32("5"))).unwrap();
	assert_eq!(params.get_named("v"), Some(&Value::Int32(5)));
}

#[test]
fn a_scalar_descriptor_is_a_base_type() {
	let params = ordinal(r#"[{"type":{"id":"Int32"},"value":"7"}]"#).unwrap();
	assert_eq!(params.get_ordinal(0), Some(&Value::Int32(7)));
}

#[test]
fn nested_descriptors_carry_the_option_layers() {
	let params = ordinal(
		r#"[{"type":{"id":"Option","underlying":{"id":"Option","underlying":{"id":"Utf8"}}},"value":"⟪none:1⟫"},{"type":{"id":"Option","underlying":{"id":"Utf8"}},"value":"seven"}]"#,
	)
	.unwrap();
	assert_eq!(params.get_ordinal(0), Some(&Value::none_of(ValueType::Utf8)));
	assert_eq!(params.get_ordinal(1), Some(&Value::Utf8("seven".to_string())));
}

#[test]
fn the_none_type_name_is_unknown() {
	let err = from_str::<WireValue>(r#"{"type":{"id":"None"},"value":"⟪none⟫"}"#).unwrap_err().to_string();
	assert!(err.contains("unknown type id `None`"), "{err}");
}

#[test]
fn an_ordinal_error_names_the_index_and_the_type() {
	let err =
		ordinal(r#"[{"type":{"id":"Int32"},"value":"1"},{"type":{"id":"Int32"},"value":"abc"}]"#).unwrap_err();
	assert_eq!(err, "parameter $2: invalid data: cannot parse 'abc' as Int32");
}

#[test]
fn a_named_error_names_the_parameter_and_the_type() {
	let params = from_str::<WireParams>(r#"{"id":{"type":{"id":"Int32"},"value":"⟪none⟫"}}"#).unwrap();
	let err = params.into_params().unwrap_err();
	assert_eq!(err, "parameter $id: invalid data: none marker for non-Option type Int32");
}
