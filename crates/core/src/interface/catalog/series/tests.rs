// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;

use super::*;

#[test]
fn every_field_survives_a_round_trip_at_the_declared_width() {
	let metadata = SeriesPartitionMetadata {
		row_count: 42,
		oldest_key: 100,
		newest_key: 900,
		sequence_counter: 7,
		last_write_at: DateTime::from_order(1_700_000_000_000_000_000),
		dirty_from_key: 512,
		dirty_to_key: 1024,
	};

	let row = encode_series_partition_metadata(&metadata);

	assert_eq!(row.len(), SERIES_PARTITION_METADATA_WIDTH);
	assert_eq!(decode_series_partition_metadata(&row).unwrap(), metadata);
}

#[test]
fn the_key_bounds_do_not_swap_because_they_select_which_buckets_materialise() {
	let metadata = SeriesPartitionMetadata {
		row_count: 1,
		oldest_key: 1,
		newest_key: u64::MAX,
		sequence_counter: 0,
		last_write_at: DateTime::default(),
		dirty_from_key: u64::MAX,
		dirty_to_key: 0,
	};

	let decoded = decode_series_partition_metadata(&encode_series_partition_metadata(&metadata)).unwrap();

	assert_eq!(decoded.oldest_key, 1);
	assert_eq!(decoded.newest_key, u64::MAX);
}

#[test]
fn a_row_of_the_wrong_width_is_rejected_rather_than_rewinding_the_sequence_counter() {
	assert!(decode_series_partition_metadata(&EncodedPodRow::new(&[0u8; 32])).is_err());
	assert!(decode_series_partition_metadata(&EncodedPodRow::new(&[0u8; 55])).is_err());
	assert!(decode_series_partition_metadata(&EncodedPodRow::new(&[0u8; 57])).is_err());
}

#[test]
fn the_last_write_stamp_does_not_collide_with_the_sequence_counter() {
	let metadata = SeriesPartitionMetadata {
		row_count: 0,
		oldest_key: 0,
		newest_key: 0,
		sequence_counter: u64::MAX,
		last_write_at: DateTime::from_order(1),
		dirty_from_key: u64::MAX,
		dirty_to_key: 0,
	};

	let decoded = decode_series_partition_metadata(&encode_series_partition_metadata(&metadata)).unwrap();

	assert_eq!(decoded.sequence_counter, u64::MAX);
	assert_eq!(decoded.last_write_at, DateTime::from_order(1));
}

#[test]
fn a_negative_datetime_gives_no_series_key() {
	let key = SeriesKey::DateTime {
		column: "ts".to_string(),
		precision: TimestampPrecision::Nanosecond,
	};

	assert_eq!(key.key_to_u64(Value::DateTime(DateTime::from_nanos(-1))), None);
}

use reifydb_value::value::{
	constraint::{Constraint, TypeConstraint, bytes::FieldBytes},
	dictionary::DictionaryId,
	sumtype::SumTypeId,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};

use super::{Series, SeriesKey};
use crate::{
	common::TimeSource,
	interface::catalog::{
		column::{Column, ColumnIndex},
		id::{buffer::SeriesId, column::ColumnId, object::NamespaceId},
	},
};

fn column(index: u8, name: &str, constraint: TypeConstraint, dictionary_id: Option<DictionaryId>) -> Column {
	Column {
		id: ColumnId(index as u64),
		name: name.to_string(),
		constraint,
		properties: vec![],
		index: ColumnIndex(index),
		auto_increment: false,
		dictionary_id,
	}
}

#[test]
fn test_encoding_user_fields_keep_extension_tags() {
	let data = [
		("label", TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(50)))),
		("region", TypeConstraint::of(ValueType::Utf8)),
		("id", TypeConstraint::of(ValueType::Uuid7)),
		("maybe", TypeConstraint::optional_of(ValueType::Int32)),
	];
	let mut columns = vec![column(0, "ts", TypeConstraint::of(ValueType::Int64), None)];
	for (i, (name, constraint)) in data.iter().enumerate() {
		let dictionary = (*name == "region").then_some(DictionaryId(3));
		columns.push(column(i as u8 + 1, name, constraint.clone(), dictionary));
	}
	let series = Series {
		id: SeriesId::persistent(1),
		namespace: NamespaceId(1),
		name: "s".to_string(),
		columns,
		row_shape: RowShapeId(1),
		tag: Some(SumTypeId(9)),
		key: SeriesKey::Integer {
			column: "ts".to_string(),
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
		encoding: None,
	};

	let fields = series.encoding_user_fields();

	let names: Vec<&str> = fields.iter().map(|(name, _)| name.as_str()).collect();
	assert_eq!(
		names,
		vec!["ts", "tag", "label", "region", "id", "maybe"],
		"key, tag, then data; no system columns"
	);
	let expected = [
		(
			"label",
			FieldType {
				value_type: ValueType::Utf8,
				optional: false,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			},
		),
		(
			"region",
			FieldType {
				value_type: ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
				optional: false,
				bytes_max: None,
				dictionary_id: Some(DictionaryId(3)),
				sumtype: None,
				none_only: false,
			},
		),
		(
			"id",
			FieldType {
				value_type: ValueType::Uuid7,
				optional: false,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			},
		),
		(
			"maybe",
			FieldType {
				value_type: ValueType::Int32,
				optional: true,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			},
		),
	];
	for (name, expected) in expected.iter() {
		let (_, field) = fields.iter().find(|(n, _)| n == name).unwrap();
		assert_eq!(field, expected, "field {name} must equal the seal scan field");
	}
	let is_optional = |name: &str| fields.iter().find(|(n, _)| n == name).unwrap().1.optional;
	assert!(is_optional("maybe"));
	assert!(!is_optional("ts"));
}

#[test]
fn a_catalog_dictionary_column_lays_out_with_its_declared_type() {
	// A bare dictionary id layout loses the decoded type, so a none from it can never cast back to utf8.
	let series = Series {
		id: SeriesId::persistent(1),
		namespace: NamespaceId(1),
		name: "s".to_string(),
		columns: vec![
			column(0, "ts", TypeConstraint::of(ValueType::Int64), None),
			column(1, "token", TypeConstraint::optional_of(ValueType::Utf8), Some(DictionaryId(4))),
		],
		row_shape: RowShapeId(1),
		tag: None,
		key: SeriesKey::Integer {
			column: "ts".to_string(),
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
		encoding: None,
	};

	let fields = series.encoding_user_fields();

	let (_, token) = fields.iter().find(|(name, _)| name == "token").unwrap();
	assert_eq!(token.value_type, ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)));
	assert_eq!((token.optional, token.dictionary_id), (true, Some(DictionaryId(4))));
}
