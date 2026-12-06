// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use arrow_schema::{DataType, Field, TimeUnit, extension::EXTENSION_TYPE_NAME_KEY};
use serde_json::{Value, from_str};

use super::{FieldType, from_field, to_field};
use crate::value::{
	constraint::{bytes::FieldBytes, precision::Precision, scale::Scale},
	dictionary::DictionaryId,
	value_type::ValueType,
};

fn plain(value_type: ValueType) -> FieldType {
	FieldType {
		value_type: Some(value_type),
		..FieldType::default()
	}
}

fn container(value_type: ValueType) -> FieldType {
	FieldType {
		value_type: Some(value_type.clone()),
		declared_type: Some(value_type),
		..FieldType::default()
	}
}

fn every_bare_field_type() -> Vec<FieldType> {
	let mut field_types: Vec<FieldType> = [
		ValueType::Bool,
		ValueType::Float32,
		ValueType::Float64,
		ValueType::Int1,
		ValueType::Int16,
		ValueType::Int32,
		ValueType::Int64,
		ValueType::Int128,
		ValueType::Utf8,
		ValueType::Enum("s::status".to_string()),
		ValueType::Uint1,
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
		ValueType::Decimal {
			precision: Precision::new(10),
			scale: Scale::new(2),
		},
		ValueType::Decimal {
			precision: Precision::MAX,
			scale: Scale::new(10),
		},
		ValueType::Any,
		ValueType::DictionaryId,
		ValueType::Digest {
			inner: Box::new(ValueType::Float64),
			accuracy: 10_000,
		},
	]
	.into_iter()
	.map(plain)
	.collect();
	field_types.extend([
		FieldType {
			bytes_max: Some(FieldBytes::new(64)),
			..plain(ValueType::Utf8)
		},
		FieldType {
			bytes_max: Some(FieldBytes::new(64)),
			..plain(ValueType::Blob)
		},
		FieldType {
			dictionary_id: Some(DictionaryId(7)),
			..plain(ValueType::DictionaryId)
		},
		container(ValueType::List(Box::new(ValueType::Int32))),
		container(ValueType::Record(vec![
			("a".to_string(), ValueType::Int32),
			("b".to_string(), ValueType::Utf8),
		])),
		container(ValueType::Tuple(vec![ValueType::Int32, ValueType::Utf8])),
	]);
	field_types
}

fn optional(field_type: &FieldType) -> FieldType {
	FieldType {
		value_type: field_type.value_type.clone().map(|value_type| ValueType::Option(Box::new(value_type))),
		..field_type.clone()
	}
}

fn tagged_field(data_type: DataType, name: &str) -> Field {
	Field::new("c", data_type, false)
		.with_metadata(HashMap::from([(EXTENSION_TYPE_NAME_KEY.to_string(), name.to_string())]))
}

fn refusal(field: &Field) -> String {
	from_field(field).expect_err("the field must be refused").diagnostic().message
}

#[test]
fn every_value_type_round_trips_bare_and_in_option() {
	for bare in every_bare_field_type() {
		for field_type in [bare.clone(), optional(&bare)] {
			let field = to_field("c", &field_type);
			assert_eq!(from_field(&field).unwrap(), field_type, "round trip through {field:?}");
		}
	}
}

#[test]
fn an_untyped_none_and_an_optional_any_stay_distinct() {
	let untyped = to_field("c", &FieldType::default());
	let optional_any = to_field("c", &plain(ValueType::Option(Box::new(ValueType::Any))));
	assert_eq!(untyped.data_type(), &DataType::Null);
	assert!(untyped.is_nullable());
	assert_eq!(optional_any.data_type(), &DataType::LargeBinary);
	assert_eq!(optional_any.extension_type_name(), Some("reifydb.any"));
	assert!(optional_any.is_nullable());
	assert_eq!(from_field(&untyped).unwrap(), FieldType::default());
	assert_eq!(from_field(&optional_any).unwrap(), plain(ValueType::Option(Box::new(ValueType::Any))));
}

#[test]
fn tags_and_metadata_match_the_type_map() {
	let cases = [
		(plain(ValueType::Int32), DataType::Int32, None, None),
		(plain(ValueType::Int128), DataType::FixedSizeBinary(16), Some("reifydb.int128"), None),
		(plain(ValueType::Uint128), DataType::FixedSizeBinary(16), Some("reifydb.uint128"), None),
		(plain(ValueType::Uuid4), DataType::FixedSizeBinary(16), Some("reifydb.uuid4"), None),
		(plain(ValueType::Uuid7), DataType::FixedSizeBinary(16), Some("reifydb.uuid7"), None),
		(plain(ValueType::IdentityId), DataType::FixedSizeBinary(16), Some("reifydb.identity_id"), None),
		(plain(ValueType::DictionaryId), DataType::FixedSizeBinary(17), Some("reifydb.dictionary_id"), None),
		(
			FieldType {
				dictionary_id: Some(DictionaryId(7)),
				..plain(ValueType::DictionaryId)
			},
			DataType::FixedSizeBinary(17),
			Some("reifydb.dictionary_id"),
			Some(r#"{"dictionary_id":7}"#),
		),
		(plain(ValueType::Utf8), DataType::LargeUtf8, None, None),
		(
			FieldType {
				bytes_max: Some(FieldBytes::new(64)),
				..plain(ValueType::Utf8)
			},
			DataType::LargeUtf8,
			Some("reifydb.utf8"),
			Some(r#"{"bytes_max":64}"#),
		),
		(plain(ValueType::Blob), DataType::LargeBinary, Some("reifydb.blob"), None),
		(
			FieldType {
				bytes_max: Some(FieldBytes::new(64)),
				..plain(ValueType::Blob)
			},
			DataType::LargeBinary,
			Some("reifydb.blob"),
			Some(r#"{"bytes_max":64}"#),
		),
		(plain(ValueType::Any), DataType::LargeBinary, Some("reifydb.any"), None),
		(
			container(ValueType::List(Box::new(ValueType::Int32))),
			DataType::LargeBinary,
			Some("reifydb.any"),
			Some(r#"{"declared_type":{"List":"Int32"}}"#),
		),
		(
			plain(ValueType::Digest {
				inner: Box::new(ValueType::Float64),
				accuracy: 10_000,
			}),
			DataType::LargeBinary,
			Some("reifydb.digest"),
			Some(r#"{"accuracy":10000,"inner":"Float64"}"#),
		),
		(
			plain(ValueType::DateTime),
			DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
			None,
			None,
		),
		(
			plain(ValueType::Decimal {
				precision: Precision::new(38),
				scale: Scale::new(2),
			}),
			DataType::Decimal128(38, 2),
			None,
			None,
		),
		(
			plain(ValueType::Decimal {
				precision: Precision::new(39),
				scale: Scale::new(2),
			}),
			DataType::Decimal256(39, 2),
			None,
			None,
		),
	];
	for (field_type, data_type, name, metadata) in cases {
		let field = to_field("c", &field_type);
		assert_eq!(field.data_type(), &data_type, "arrow type of {field_type:?}");
		assert_eq!(field.extension_type_name(), name, "tag of {field_type:?}");
		assert_eq!(
			field.extension_type_metadata().map(|text| from_str::<Value>(text).unwrap()),
			metadata.map(|text| from_str::<Value>(text).unwrap()),
			"metadata of {field_type:?}"
		);
	}
}

#[test]
fn list_record_and_tuple_ride_in_any_with_their_declared_type() {
	for value_type in [
		ValueType::List(Box::new(ValueType::Int32)),
		ValueType::Record(vec![("a".to_string(), ValueType::Int32)]),
		ValueType::Tuple(vec![ValueType::Int32, ValueType::Utf8]),
	] {
		let field = to_field("c", &container(value_type.clone()));
		assert_eq!(field.data_type(), &DataType::LargeBinary);
		assert_eq!(field.extension_type_name(), Some("reifydb.any"));
		assert_eq!(from_field(&field).unwrap().value_type, Some(value_type));
	}
}

#[test]
fn an_untagged_fixed_size_binary_16_is_refused() {
	let message = refusal(&Field::new("c", DataType::FixedSizeBinary(16), false));
	assert!(message.contains("FixedSizeBinary(16)"), "{message}");
}

#[test]
fn an_untagged_large_binary_is_refused() {
	let message = refusal(&Field::new("c", DataType::LargeBinary, false));
	assert!(message.contains("LargeBinary"), "{message}");
}

#[test]
fn an_unknown_reifydb_tag_is_refused() {
	let message = refusal(&tagged_field(DataType::LargeBinary, "reifydb.foo"));
	assert!(message.contains("reifydb.foo"), "{message}");
}

#[test]
fn a_tag_over_the_wrong_arrow_type_is_refused() {
	let message = refusal(&tagged_field(DataType::FixedSizeBinary(17), "reifydb.uuid4"));
	assert!(message.contains("reifydb.uuid4"), "{message}");
}

#[test]
fn an_untagged_large_utf8_reads_as_utf8_with_no_limit() {
	assert_eq!(from_field(&Field::new("c", DataType::LargeUtf8, false)).unwrap(), plain(ValueType::Utf8));
}

#[test]
#[should_panic(expected = "the details do not fit the value type")]
fn a_detail_that_does_not_fit_its_type_panics() {
	to_field(
		"c",
		&FieldType {
			bytes_max: Some(FieldBytes::new(8)),
			..plain(ValueType::Int32)
		},
	);
}

#[test]
#[should_panic(expected = "a nested Option has no arrow field")]
fn a_nested_option_panics() {
	to_field("c", &plain(ValueType::Option(Box::new(ValueType::Option(Box::new(ValueType::Int32))))));
}

#[test]
fn from_a_value_type_sets_only_the_value_type() {
	let optional = ValueType::Option(Box::new(ValueType::Utf8));
	assert_eq!(
		FieldType::from(optional.clone()),
		FieldType {
			value_type: Some(optional),
			bytes_max: None,
			dictionary_id: None,
			declared_type: None,
			sumtype: None,
		}
	);
	assert_eq!(FieldType::from(ValueType::Int32), plain(ValueType::Int32));
}
