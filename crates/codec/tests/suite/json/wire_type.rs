// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::json::wire_type::{WireValueType, from_json, to_json};
use reifydb_value::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::{ValueType, scalar::ScalarType, type_spec::TypeSpec},
};
use serde_json::{Value as JsonValue, from_str, from_value, json, to_value};

// The wire names a type by its `id` and carries the types it wraps under `underlying`. Requests and
// responses share this rendering, so a type that survives one direction must survive the other; the
// round trip tests below are what keep the two directions from drifting apart.

fn option(inner: ValueType) -> TypeSpec {
	TypeSpec::optional(inner)
}

fn bare(ty: ValueType) -> TypeSpec {
	TypeSpec::bare(ty)
}

fn round_trip(ty: TypeSpec) {
	let rendered = to_json(&ty);
	assert_eq!(from_json(&rendered), Ok(ty.clone()), "{ty} did not survive the round trip: {rendered}");
}

#[test]
fn a_scalar_type_is_an_object_naming_it_and_never_a_bare_string() {
	// A bare "Utf8" was the old rendering. Every type is an object now, so a consumer reads one shape
	// instead of branching on whether the type happens to wrap something.
	assert_eq!(to_json(&bare(ValueType::Utf8)), json!({"id": "Utf8"}));
	assert_eq!(to_json(&bare(ValueType::Int32)), json!({"id": "Int32"}));
	assert_eq!(to_json(&bare(ValueType::Bool)), json!({"id": "Bool"}));
}

#[test]
fn a_scalar_type_carries_no_underlying_key_at_all() {
	let rendered = to_json(&bare(ValueType::Int32));
	assert!(
		rendered.get("underlying").is_none(),
		"a type that wraps nothing must omit the key rather than send an empty one: {rendered}"
	);
}

#[test]
fn an_option_names_option_as_the_id_and_the_wrapped_type_as_the_underlying() {
	assert_eq!(to_json(&option(ValueType::Int32)), json!({"id": "Option", "underlying": {"id": "Int32"}}));
}

#[test]
fn a_list_carries_its_element_type_as_a_single_underlying_object() {
	assert_eq!(
		to_json(&bare(ValueType::list_of(ValueType::Int32))),
		json!({"id": "List", "underlying": {"id": "Int32"}})
	);
}

#[test]
fn a_tuple_carries_its_members_as_an_ordered_underlying_array() {
	let ty = bare(ValueType::tuple(vec![bare(ValueType::Int32), bare(ValueType::Utf8), option(ValueType::Bool)]));
	assert_eq!(
		to_json(&ty),
		json!({
			"id": "Tuple",
			"underlying": [
				{"id": "Int32"},
				{"id": "Utf8"},
				{"id": "Option", "underlying": {"id": "Bool"}}
			]
		})
	);
}

#[test]
fn a_record_carries_named_fields_so_the_order_and_the_names_both_survive() {
	let ty = bare(ValueType::record(vec![
		("id".to_string(), bare(ValueType::Int32)),
		("label".to_string(), option(ValueType::Utf8)),
	]));
	assert_eq!(
		to_json(&ty),
		json!({
			"id": "Record",
			"underlying": [
				{"name": "id", "type": {"id": "Int32"}},
				{"name": "label", "type": {"id": "Option", "underlying": {"id": "Utf8"}}}
			]
		})
	);
}

#[test]
fn every_type_the_wire_can_carry_survives_a_round_trip() {
	for ty in [
		ValueType::Bool,
		ValueType::Float32,
		ValueType::Float64,
		ValueType::Int8,
		ValueType::Int16,
		ValueType::Int32,
		ValueType::Int64,
		ValueType::Int128,
		ValueType::Utf8,
		ValueType::Uint8,
		ValueType::Uint16,
		ValueType::Uint32,
		ValueType::Uint64,
		ValueType::Uint128,
		ValueType::Date,
		ValueType::DateTime,
		ValueType::Time,
		ValueType::Duration,
		ValueType::IdentityId,
		ValueType::Uuid4,
		ValueType::Uuid7,
		ValueType::Blob,
		ValueType::DECIMAL,
		ValueType::decimal(Precision::new(10), Scale::new(2)),
		ValueType::decimal(Precision::new(76), Scale::new(76)),
		ValueType::Any,
		ValueType::DictionaryId(ScalarType::Utf8),
	] {
		round_trip(bare(ty));
	}
}

#[test]
fn the_wrapping_types_survive_a_round_trip_including_nested_ones() {
	round_trip(option(ValueType::Int32));
	round_trip(bare(ValueType::list(option(ValueType::Int32))));
	round_trip(bare(ValueType::tuple(vec![bare(ValueType::Int32), option(ValueType::Utf8)])));
	round_trip(bare(ValueType::record(vec![
		("a".to_string(), bare(ValueType::Int32)),
		("b".to_string(), bare(ValueType::list_of(ValueType::Utf8))),
	])));
}

#[test]
fn the_serde_impls_agree_with_the_json_helpers() {
	// ResponseColumn and the request parameters both go through serde rather than the helpers, so a
	// helper that drifts from the impl would corrupt the wire while these helpers still looked right.
	for ty in [bare(ValueType::Int32), option(ValueType::Int32)] {
		let wire = WireValueType(ty.clone());
		assert_eq!(to_value(&wire).unwrap(), to_json(&ty));
		assert_eq!(from_value::<WireValueType>(to_json(&ty)).unwrap(), wire);
	}
}

#[test]
fn a_type_that_is_not_an_object_is_rejected_rather_than_guessed_at() {
	// The old rendering sent a bare string for a scalar. Accepting it would leave two spellings alive.
	let err = from_json(&JsonValue::String("Int32".to_string())).unwrap_err();
	assert!(err.contains("expected a type descriptor object"), "{err}");
}

#[test]
fn a_descriptor_without_an_id_is_rejected() {
	let err = from_json(&json!({"underlying": {"id": "Int32"}})).unwrap_err();
	assert!(err.contains("missing a string `id`"), "{err}");
}

#[test]
fn an_unknown_id_is_reported_by_name_so_the_caller_can_see_the_typo() {
	let err = from_json(&json!({"id": "Utf9"})).unwrap_err();
	assert!(err.contains("unknown type id `Utf9`"), "{err}");
}

#[test]
fn a_wrapping_type_without_its_underlying_is_rejected_rather_than_defaulted() {
	// Silently reading a bare Option as Option(Any) would hand the decoder a type the server never sent.
	let err = from_json(&json!({"id": "Option"})).unwrap_err();
	assert!(err.contains("needs an `underlying` type"), "{err}");

	let err = from_json(&json!({"id": "Tuple"})).unwrap_err();
	assert!(err.contains("needs an `underlying` array"), "{err}");
}

#[test]
fn a_record_field_missing_its_name_or_type_is_rejected() {
	let err = from_json(&json!({"id": "Record", "underlying": [{"type": {"id": "Int32"}}]})).unwrap_err();
	assert!(err.contains("missing `name`"), "{err}");

	let err = from_json(&json!({"id": "Record", "underlying": [{"name": "a"}]})).unwrap_err();
	assert!(err.contains("missing `type`"), "{err}");
}

#[test]
fn a_descriptor_parses_from_the_text_a_client_would_actually_send() {
	let wire: WireValueType = from_str(r#"{"id":"Option","underlying":{"id":"Utf8"}}"#).unwrap();
	assert_eq!(wire.0, option(ValueType::Utf8));
}

#[test]
fn a_family_type_carries_its_precision_and_scale() {
	// Without the params a client reads every int column as int(76) and every decimal at scale 10.
	assert_eq!(
		to_json(&bare(ValueType::decimal(Precision::new(10), Scale::new(2)))),
		json!({"id": "Decimal", "precision": 10, "scale": 2})
	);
	assert_eq!(
		to_json(&option(ValueType::decimal(Precision::new(5), Scale::new(0)))),
		json!({"id": "Option", "underlying": {"id": "Decimal", "precision": 5, "scale": 0}})
	);
}

#[test]
fn a_family_descriptor_without_params_reads_as_the_bare_default() {
	// An older client sends a bare id; it must mean the bare RQL type, not an error or a narrow column.
	assert_eq!(from_json(&json!({"id": "Decimal"})), Ok(bare(ValueType::DECIMAL)));
	assert_eq!(
		from_json(&json!({"id": "Decimal", "precision": 20})),
		Ok(bare(ValueType::decimal(Precision::new(20), Scale::new(10))))
	);
}

#[test]
fn a_family_descriptor_with_invalid_params_is_rejected() {
	// A precision past 76 or a scale past the precision has no storage layout, so it must never be accepted.
	for bad in [
		json!({"id": "Decimal", "precision": 5, "scale": 6}),
		json!({"id": "Decimal", "precision": 5, "scale": -1}),
	] {
		assert!(from_json(&bad).is_err(), "{bad} must be rejected");
	}
}
