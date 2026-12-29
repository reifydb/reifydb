// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Round-trip coverage for the canonical value codec: every Value variant, the none-with-inner-type
//! matrix across inner types (the bug class that motivated the codec crate), and adversarial
//! truncation (every prefix of a valid encoding must decode to Err, never panic).

use std::str::FromStr;

use ethnum::I256;
use reifydb_codec::{
	error::{DecodeError, EncodeError},
	value::{decode_value, encode_value},
};
use reifydb_value::value::{
	Value,
	blob::Blob,
	constraint::{precision::Precision, scale::Scale},
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::DictionaryEntryId,
	duration::Duration,
	identity::IdentityId,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::{ValueType, scalar::ScalarType, type_spec::TypeSpec},
};

fn sample_values() -> Vec<Value> {
	vec![
		Value::none(),
		Value::none_of(ValueType::Duration),
		Value::none_of(ValueType::list(TypeSpec::bare(ValueType::Int32))),
		Value::none_of(ValueType::record(vec![
			("a".to_string(), TypeSpec::bare(ValueType::Int32)),
			("b".to_string(), TypeSpec::optional(ValueType::Utf8)),
		])),
		Value::none_of(ValueType::tuple(vec![
			TypeSpec::bare(ValueType::Bool),
			TypeSpec::bare(ValueType::Blob),
		])),
		Value::Bool(true),
		Value::Bool(false),
		Value::Float32(OrderedF32::try_from(3.5f32).unwrap()),
		Value::Float64(OrderedF64::try_from(-2.25f64).unwrap()),
		Value::Int8(i8::MIN),
		Value::Int16(i16::MAX),
		Value::Int32(-42),
		Value::Int64(i64::MIN),
		Value::Int128(i128::MAX),
		Value::Utf8(String::new()),
		Value::Utf8("hello \u{1F980} world".to_string()),
		Value::Uint8(u8::MAX),
		Value::Uint16(0),
		Value::Uint32(u32::MAX),
		Value::Uint64(u64::MAX),
		Value::Uint128(u128::MAX),
		Value::Date(Date::from_days_since_epoch(0).unwrap()),
		Value::Date(Date::from_days_since_epoch(-719162).unwrap()),
		Value::DateTime(DateTime::from_nanos(1_700_000_000_000_000_000)),
		Value::Time(Time::from_nanos_since_midnight(0).unwrap()),
		Value::Duration(Duration::new(1, 2, 3_000_000_000).unwrap()),
		Value::IdentityId(IdentityId::new(Uuid7(uuid::Uuid::from_u128(7)))),
		Value::Uuid4(Uuid4(uuid::Uuid::nil())),
		Value::Uuid7(Uuid7(uuid::Uuid::from_u128(0x0123_4567_89ab_cdef))),
		Value::Blob(Blob::new(vec![])),
		Value::Blob(Blob::new(vec![0x00, 0xff, 0x7f])),
		Value::Decimal(Decimal::from_str("-3.14159265358979").unwrap()),
		Value::Decimal(Decimal::from_str("0.00").unwrap()),
		Value::Decimal(Decimal::from_str(&format!("-0.{}", "9".repeat(76))).unwrap()),
		Value::Any(Box::new(Value::Int32(5))),
		Value::Any(Box::new(Value::Any(Box::new(Value::Utf8("nested".to_string()))))),
		Value::Any(Box::new(Value::none_of(ValueType::Duration))),
		Value::dictionary_id(DictionaryEntryId::U8(1), ScalarType::Utf8),
		Value::dictionary_id(DictionaryEntryId::U16(300), ScalarType::Utf8),
		Value::dictionary_id(DictionaryEntryId::U32(70_000), ScalarType::Utf8),
		Value::dictionary_id(DictionaryEntryId::U64(5_000_000_000), ScalarType::Utf8),
		Value::dictionary_id(DictionaryEntryId::U128(u128::MAX), ScalarType::Utf8),
		Value::Type(ValueType::Duration),
		Value::Type(ValueType::record(vec![("x".to_string(), TypeSpec::bare(ValueType::Float64))])),
		Value::list_literal(vec![]),
		Value::list_literal(vec![
			Value::Int32(1),
			Value::Utf8("two".to_string()),
			Value::none_of(ValueType::Int32),
		]),
		Value::record_literal(vec![
			("name".to_string(), Value::Utf8("reify".to_string())),
			("count".to_string(), Value::Int64(9)),
		]),
		Value::tuple_literal(vec![Value::Bool(true), Value::Blob(Blob::new(vec![1, 2, 3]))]),
	]
}

fn assert_value_eq(expected: &Value, actual: &Value) {
	match (expected, actual) {
		(
			Value::None {
				inner: l,
			},
			Value::None {
				inner: r,
			},
		) => {
			assert_eq!(l, r, "none inner type must round-trip exactly");
		}
		(Value::Decimal(l), Value::Decimal(r)) => {
			assert_eq!(l, r);
			assert_eq!(l.scale(), r.scale(), "decimal scale must round-trip exactly");
		}
		_ => assert_eq!(expected, actual),
	}
}

#[test]
fn every_sample_value_round_trips() {
	for value in sample_values() {
		let encoded = encode_value(&value).unwrap_or_else(|e| panic!("encode failed for {value:?}: {e}"));
		let decoded = decode_value(&encoded).unwrap_or_else(|e| panic!("decode failed for {value:?}: {e}"));
		assert_value_eq(&value, &decoded);
	}
}

#[test]
fn none_inner_matrix_round_trips() {
	let scalar_inners = [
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
		ValueType::decimal(Precision::new(76), Scale::new(0)),
		ValueType::Any,
		ValueType::DictionaryId(ScalarType::Utf8),
	];
	for inner in scalar_inners {
		let value = Value::none_of(inner.clone());
		let encoded =
			encode_value(&value).unwrap_or_else(|e| panic!("encode failed for none of {inner:?}: {e}"));
		match decode_value(&encoded) {
			Ok(Value::None {
				inner: decoded_inner,
			}) => {
				assert_eq!(inner, decoded_inner, "inner type mismatch");
			}
			other => panic!("expected none of {inner:?}, got {other:?}"),
		}
	}
}

#[test]
fn truncated_encodings_error_and_never_panic() {
	for value in sample_values() {
		let encoded = encode_value(&value).unwrap();
		for cut in 0..encoded.len() {
			if let Ok(decoded) = decode_value(&encoded[..cut]) {
				panic!(
					"truncated encoding of {value:?} at {cut}/{} unexpectedly decoded to {decoded:?}",
					encoded.len()
				)
			}
		}
	}
}

#[test]
fn unknown_and_reserved_tag_bytes_error() {
	assert!(decode_value(&[0x3F]).is_err(), "kind 63 is reserved");
	assert!(decode_value(&[0x20]).is_err(), "kind 32 is unassigned");
	assert!(decode_value(&[0xFF]).is_err(), "0xFF alone is not a valid value encoding");
}

#[test]
fn trailing_bytes_are_rejected() {
	let mut encoded = encode_value(&Value::Bool(true)).unwrap();
	encoded.push(0x00);
	assert!(decode_value(&encoded).is_err());
}

#[test]
fn a_family_payload_outside_its_type_is_rejected() {
	// The 32 byte slot can hold values the type cannot, so decode must refuse them instead of building an invalid
	// value.
	let mut decimal = encode_value(&Value::Decimal(Decimal::zero())).unwrap()[..1].to_vec();
	decimal.push(77);
	decimal.extend_from_slice(&I256::ONE.to_le_bytes());
	assert!(decode_value(&decimal).is_err(), "decimal scale past 76");
}

#[test]
fn none_of_enum_keeps_its_sumtype_name() {
	// The enum name is the only thing that tells which sumtype a none belongs to, so it must survive encode.
	let value = Value::none_of(ValueType::enum_named("color"));
	let decoded = decode_value(&encode_value(&value).unwrap()).unwrap();
	assert_value_eq(&value, &decoded);
}

#[test]
fn enum_nested_in_list_and_record_types_round_trips() {
	// A nested enum name must not be dropped or shift the bytes of the types that follow it.
	let values = [
		Value::none_of(ValueType::list(TypeSpec::optional(ValueType::enum_named("color")))),
		Value::none_of(ValueType::record(vec![
			("shade".to_string(), TypeSpec::bare(ValueType::enum_named("color"))),
			("size".to_string(), TypeSpec::optional(ValueType::Int32)),
		])),
	];
	for value in values {
		let decoded = decode_value(&encode_value(&value).unwrap()).unwrap();
		assert_value_eq(&value, &decoded);
	}
}

#[test]
fn enum_name_longer_than_u16_is_refused_at_encode() {
	// A u16 length prefix would silently truncate a longer name and corrupt every byte after it.
	let value = Value::none_of(ValueType::enum_named("x".repeat(u16::MAX as usize + 1)));
	assert!(matches!(encode_value(&value), Err(EncodeError::UnsupportedType(_))));
	let fits = Value::none_of(ValueType::enum_named("x".repeat(u16::MAX as usize)));
	assert_value_eq(&fits, &decode_value(&encode_value(&fits).unwrap()).unwrap());
}

#[test]
fn enum_name_with_invalid_utf8_is_refused_at_decode() {
	// Decode must never build an enum type whose name is not valid UTF-8.
	let mut encoded = encode_value(&Value::none_of(ValueType::enum_named("ab"))).unwrap();
	let len = encoded.len();
	encoded[len - 2] = 0xFF;
	encoded[len - 1] = 0xFE;
	assert!(matches!(decode_value(&encoded), Err(DecodeError::InvalidData(_))));
}

#[test]
fn equal_records_with_nested_lists_decode_to_what_was_encoded() {
	// Record and list types alternate here, so a decoder that takes a repeated type from the wrong place loses a
	// field.
	let record = |id: i32, tags: &[&str]| {
		Value::record_literal(vec![
			("id".to_string(), Value::Int32(id)),
			(
				"tags".to_string(),
				Value::list_literal(tags.iter().map(|tag| Value::Utf8(tag.to_string())).collect()),
			),
			(
				"pair".to_string(),
				Value::tuple_literal(vec![Value::Bool(id % 2 == 0), Value::Int64(id as i64)]),
			),
		])
	};
	let other = Value::record_literal(vec![("id".to_string(), Value::Utf8("another shape".to_string()))]);
	let items: Vec<Value> = (0..100)
		.map(|id| match id % 10 {
			9 => Value::Any(Box::new(other.clone())),
			_ => Value::Any(Box::new(record(id, &["a", "b"]))),
		})
		.collect();
	let value = Value::list_literal(items);

	let bytes = encode_value(&value).unwrap();
	assert_eq!(decode_value(&bytes).unwrap(), value);
	for cut in [1, bytes.len() / 3, bytes.len() / 2, bytes.len() - 1] {
		assert!(
			decode_value(&bytes[..cut]).is_err(),
			"a value cut at {cut} of {} must be refused",
			bytes.len()
		);
	}
}
