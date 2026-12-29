// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::json::{from::parse_value, none_marker};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::{Decimal, parse::parse_decimal},
		duration::Duration,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		time::Time,
		uuid::parse::{parse_uuid4, parse_uuid7},
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

fn option(inner: ValueType) -> TypeSpec {
	TypeSpec::optional(inner)
}

fn uuid7() -> reifydb_value::value::uuid::Uuid7 {
	parse_uuid7(Fragment::internal("01890000-0000-7000-8000-000000000001")).unwrap()
}

fn base_values() -> Vec<Value> {
	vec![
		Value::Bool(true),
		Value::Float32(OrderedF32::try_from(1.5f32).unwrap()),
		Value::Float64(OrderedF64::try_from(-2.25f64).unwrap()),
		Value::Int8(-8),
		Value::Int16(-16),
		Value::Int32(-32),
		Value::Int64(-64),
		Value::Int128(-128),
		Value::Utf8("hello".to_string()),
		Value::Uint8(8),
		Value::Uint16(16),
		Value::Uint32(32),
		Value::Uint64(64),
		Value::Uint128(128),
		Value::Date(Date::from_ymd(2024, 3, 5).unwrap()),
		Value::DateTime(DateTime::from_epoch_secs(1_700_000_000).unwrap()),
		Value::Time(Time::from_hms(1, 2, 3).unwrap()),
		Value::Duration(Duration::from_seconds(90).unwrap()),
		Value::IdentityId(IdentityId::from(uuid7())),
		Value::Uuid4(parse_uuid4(Fragment::internal("550e8400-e29b-41d4-a716-446655440000")).unwrap()),
		Value::Uuid7(uuid7()),
		Value::Blob(Blob::new(vec![0xde, 0xad])),
		Value::Decimal(parse_decimal(Fragment::internal("12.345")).unwrap()),
	]
}

// the result set encoder writes a cell as its Display form, except blobs which are hex
fn result_set_text(value: &Value) -> String {
	match value {
		Value::Blob(b) => b.to_hex(),
		other => other.to_string(),
	}
}

#[test]
fn every_base_type_round_trips_through_its_result_set_text() {
	for value in base_values() {
		let ty = value.get_type();
		assert_eq!(
			parse_value(&TypeSpec::bare(ty.clone()), &result_set_text(&value)),
			Ok(value.clone()),
			"{ty}"
		);
	}
}

#[test]
fn a_present_value_on_an_option_type_is_the_base_value() {
	assert_eq!(parse_value(&option(ValueType::Int32), "7"), Ok(Value::Int32(7)));
}

#[test]
fn a_none_marker_on_an_optional_int32_names_what_it_is_a_none_of() {
	assert_eq!(parse_value(&option(ValueType::Int32), &none_marker()), Ok(Value::none_of(ValueType::Int32)));
}

#[test]
fn a_none_marker_on_a_non_option_type_is_rejected() {
	let err = parse_value(&TypeSpec::bare(ValueType::Int32), &none_marker()).unwrap_err().to_string();
	assert!(err.contains("none") && err.contains("Int32"), "{err}");
}

#[test]
fn garbage_text_is_rejected_with_the_type_in_the_message() {
	let cases = [
		(TypeSpec::bare(ValueType::Bool), "yes"),
		(TypeSpec::bare(ValueType::Int32), "abc"),
		(TypeSpec::bare(ValueType::Int8), "200"),
		(TypeSpec::bare(ValueType::Uint16), "-1"),
		(TypeSpec::bare(ValueType::Float32), "NaN"),
		(TypeSpec::bare(ValueType::Date), "2024-13-40"),
		(TypeSpec::bare(ValueType::DateTime), "yesterday"),
		(TypeSpec::bare(ValueType::Time), "25:61:00"),
		(TypeSpec::bare(ValueType::Duration), "soon"),
		(TypeSpec::bare(ValueType::Uuid4), "01890000-0000-7000-8000-000000000001"),
		(TypeSpec::bare(ValueType::Uuid7), "550e8400-e29b-41d4-a716-446655440000"),
		(TypeSpec::bare(ValueType::IdentityId), "not-a-uuid"),
		(TypeSpec::bare(ValueType::Blob), "0xzz"),
		(TypeSpec::bare(ValueType::DECIMAL), "twelve"),
		(TypeSpec::bare(ValueType::decimal(Precision::new(5), Scale::new(1))), "1.25"),
		(TypeSpec::bare(ValueType::decimal(Precision::new(3), Scale::new(1))), "100.0"),
		(option(ValueType::Int32), "abc"),
	];
	for (ty, text) in cases {
		let err = parse_value(&ty, text).unwrap_err().to_string();
		assert!(err.contains(&ty.to_string()) && err.contains(text), "{ty}: {err}");
	}
}

#[test]
fn a_family_value_is_parsed_at_the_column_scale() {
	// The column scale, not the literal's, decides the stored scale, so 1.5 must come back as 1.5000.
	let parsed =
		parse_value(&TypeSpec::bare(ValueType::decimal(Precision::new(10), Scale::new(4))), "1.5").unwrap();
	let Value::Decimal(decimal) = &parsed else {
		panic!("expected a decimal, got {parsed:?}");
	};
	assert_eq!(decimal.scale(), 4);
	assert_eq!(decimal.to_string(), "1.5000");
	assert_eq!(*decimal, Decimal::parse("1.5").unwrap());
}
