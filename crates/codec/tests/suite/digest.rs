// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::{
	json::{
		from::result_sets_from_json,
		to::result_sets_to_json,
		wire_type::{from_json, to_json},
	},
	key::serializer::KeySerializer,
	reader::Reader,
	result_set::{
		ResultSet, decode::decode_result_sets, encode::encode_result_sets, format::Encoding,
		options::EncodeOptions, rows::Rows,
	},
	row::{layout::RowLayout, view::Row},
	tag::ValueKind,
	typeinfo::{decode_type_spec, decode_value_type, encode_type_spec, encode_value_type},
	value::{decode_value, encode_value},
	writer::Writer,
};
use reifydb_testing_core::rows::typed_columns;
use reifydb_value::value::{
	Value,
	digest::Digest,
	duration::Duration,
	value_type::{ValueType, field::FieldType, scalar::ScalarType, type_spec::TypeSpec},
};
use serde_json::json;
use smallvec::{SmallVec, smallvec};

const ACCURACY: u32 = 10_000;

const SUPPORTED_INNER: [ScalarType; 13] = [
	ScalarType::Float32,
	ScalarType::Float64,
	ScalarType::Int8,
	ScalarType::Int16,
	ScalarType::Int32,
	ScalarType::Int64,
	ScalarType::Int128,
	ScalarType::Uint8,
	ScalarType::Uint16,
	ScalarType::Uint32,
	ScalarType::Uint64,
	ScalarType::Uint128,
	ScalarType::Duration,
];

fn digest_type(inner: ScalarType, accuracy: u32) -> ValueType {
	ValueType::digest(inner, accuracy)
}

fn float_digest(values: &[f64]) -> Digest {
	let mut digest = Digest::new(ScalarType::Float64, ACCURACY).unwrap();
	for value in values {
		digest.add_value(&Value::float64(*value)).unwrap();
	}
	digest
}

fn duration_digest(millis: &[i64]) -> Digest {
	let mut digest = Digest::new(ScalarType::Duration, ACCURACY).unwrap();
	for ms in millis {
		digest.add_value(&Value::Duration(Duration::from_milliseconds(*ms).unwrap())).unwrap();
	}
	digest
}

fn digest_column(rows: Vec<Option<Digest>>, inner: ScalarType) -> (FieldType, Vec<Value>) {
	let field_type = FieldType {
		optional: !rows.iter().all(Option::is_some),
		..FieldType::from(digest_type(inner, ACCURACY))
	};
	let values = rows
		.into_iter()
		.map(|row| match row {
			Some(digest) => Value::Digest(Box::new(digest)),
			None => Value::none_of(digest_type(inner, ACCURACY)),
		})
		.collect();
	(field_type, values)
}

fn result_set((field_type, values): (FieldType, Vec<Value>)) -> ResultSet {
	ResultSet {
		layout: Arc::new(RowLayout::overlay([("d".to_string(), field_type)]).unwrap()),
		rows: Rows::new(values.into_iter().map(|value| Row::new(SmallVec::new(), smallvec![value])).collect()),
		op: None,
	}
}

struct ColumnRead {
	value_type: ValueType,
	optional: bool,
	values: Vec<Value>,
}

impl ColumnRead {
	fn len(&self) -> usize {
		self.values.len()
	}

	fn get_type(&self) -> ValueType {
		self.value_type.clone()
	}

	fn get_value(&self, row: usize) -> Value {
		self.values[row].clone()
	}

	fn is_nullable(&self) -> bool {
		self.optional
	}

	fn none_at(&self, row: usize) -> bool {
		matches!(self.values[row], Value::None { .. })
	}
}

fn view(result_set: &ResultSet) -> ColumnRead {
	let (_, field_type, values) = typed_columns(&result_set.layout, &result_set.rows).remove(0);
	ColumnRead {
		value_type: field_type.value_type,
		optional: field_type.optional,
		values,
	}
}

fn sample_rows() -> Vec<Option<Digest>> {
	vec![
		Some(float_digest(&[1.0, 2.0, 3.0])),
		None,
		Some(float_digest(&[])),
		Some(float_digest(&[-5.0, 0.0, f64::INFINITY, 1e9])),
	]
}

fn assert_same_cells(expected: &ColumnRead, actual: &ColumnRead) {
	assert_eq!(expected.len(), actual.len(), "row count changed");
	for row in 0..expected.len() {
		assert_eq!(expected.get_value(row), actual.get_value(row), "row {row} changed");
	}
}

fn find(haystack: &[u8], needle: &[u8]) -> Vec<usize> {
	haystack.windows(needle.len()).enumerate().filter(|(_, w)| *w == needle).map(|(i, _)| i).collect()
}

#[test]
fn digest_kind_is_appended_last_as_tag_30() {
	// Persisted and wire tags must never shift, so a new kind only ever takes the next free number.
	assert_eq!(ValueKind::Digest.byte(), 30);
	assert_eq!(ValueKind::Enum.byte(), 31);
	assert_eq!(ValueKind::ALL.len(), 32);
	assert_eq!(ValueKind::ALL[30], ValueKind::Digest);
	assert_eq!(ValueKind::from_byte(30), Some(ValueKind::Digest));
	assert_eq!(ValueKind::from_byte(32), None);
	assert_eq!(ValueKind::of_type(&digest_type(ScalarType::Float64, ACCURACY)), ValueKind::Digest);
}

#[test]
fn digest_inner_tag_equals_value_kind_for_every_supported_inner_type() {
	// The digest bytes and the typeinfo both name the inner type; a drift between the two tables corrupts decode.
	for inner in SUPPORTED_INNER {
		let bytes = Digest::new(inner, ACCURACY).unwrap().encode();
		assert_eq!(bytes[1], ValueKind::of_type(&inner.value_type()).byte(), "digest inner tag for {inner}");
	}
}

#[test]
fn typeinfo_carries_inner_kind_and_accuracy_ppm_little_endian() {
	// The TypeScript decoder reads exactly these bytes, so the layout is pinned byte for byte.
	let mut buf = Vec::new();
	encode_value_type(&mut Writer::new(&mut buf), &digest_type(ScalarType::Duration, 12_345)).unwrap();
	assert_eq!(buf, vec![30, 18, 0x39, 0x30, 0, 0]);

	let mut buf = Vec::new();
	encode_type_spec(&mut Writer::new(&mut buf), &TypeSpec::optional(digest_type(ScalarType::Float64, ACCURACY)))
		.unwrap();
	assert_eq!(buf, vec![(1 << 6) | 30, 3, 0x10, 0x27, 0, 0]);
}

#[test]
fn typeinfo_round_trips_every_inner_type_bare_and_optional() {
	// The optional bit sits on the digest tag byte, so setting it must still reach the digest params.
	for inner in SUPPORTED_INNER {
		let ty = digest_type(inner, 1_000);
		for item in [TypeSpec::bare(ty.clone()), TypeSpec::optional(ty)] {
			let mut buf = Vec::new();
			encode_type_spec(&mut Writer::new(&mut buf), &item).unwrap();
			let mut reader = Reader::new(&buf);
			assert_eq!(decode_type_spec(&mut reader).unwrap(), item, "{item} did not survive typeinfo");
		}
	}
}

#[test]
fn typeinfo_rejects_an_unsupported_inner_type_or_accuracy_in_both_directions() {
	// A digest type that cannot be built must never be written or accepted from the wire.
	let mut buf = Vec::new();
	assert!(encode_value_type(&mut Writer::new(&mut buf), &digest_type(ScalarType::Utf8, ACCURACY)).is_err());
	assert!(encode_value_type(&mut Writer::new(&mut Vec::new()), &digest_type(ScalarType::Float64, 999)).is_err());

	let utf8_inner = [32, 9, 0x10, 0x27, 0, 0];
	assert!(decode_value_type(&mut Reader::new(&utf8_inner)).is_err());
	let accuracy_too_fine = [32, 3, 0xE7, 0x03, 0, 0];
	assert!(decode_value_type(&mut Reader::new(&accuracy_too_fine)).is_err());
	let truncated = [32, 3, 0x10];
	assert!(decode_value_type(&mut Reader::new(&truncated)).is_err());
}

#[test]
fn value_codec_round_trips_a_digest_and_a_typed_none_of_digest() {
	let digest = Value::Digest(Box::new(float_digest(&[1.0, 2.0, 3.0])));
	assert_eq!(decode_value(&encode_value(&digest).unwrap()).unwrap(), digest);

	let duration = Value::Digest(Box::new(duration_digest(&[5, 10, 250])));
	assert_eq!(decode_value(&encode_value(&duration).unwrap()).unwrap(), duration);

	// A none keeps its digest type, so the inner type and accuracy survive with no digest present.
	let none = Value::none_of(digest_type(ScalarType::Duration, ACCURACY));
	assert_eq!(decode_value(&encode_value(&none).unwrap()).unwrap(), none);
}

#[test]
fn result_set_round_trip_keeps_digests_nones_and_column_params_for_every_compression() {
	// Every compression level ends in plain for a digest; none of them may drop a row or the params.
	let data = result_set(digest_column(sample_rows(), ScalarType::Float64));
	for options in [
		EncodeOptions::default(),
		EncodeOptions::none(),
		EncodeOptions::fast(),
		EncodeOptions::max(),
		EncodeOptions::forced(Encoding::Dict),
		EncodeOptions::forced(Encoding::Rle),
	] {
		let bytes = encode_result_sets(from_ref(&data), &options).unwrap();
		let decoded = decode_result_sets(&bytes).unwrap();
		let column = view(&decoded[0]);
		assert_same_cells(&view(&data), &column);
		assert!(
			column.is_nullable(),
			"a digest column with a none row must decode as an option, got {:?}",
			column.get_type()
		);
		assert_eq!(
			(0..column.len()).map(|i| !column.none_at(i)).collect::<Vec<_>>(),
			vec![true, false, true, true]
		);
		assert_eq!(
			column.get_type(),
			digest_type(ScalarType::Float64, ACCURACY),
			"the inner column must stay a digest column"
		);
	}
}

#[test]
fn result_set_round_trip_keeps_a_duration_digest_column_without_nones() {
	let data = result_set(digest_column(
		vec![Some(duration_digest(&[1, 2, 3])), Some(duration_digest(&[-7, 90_000]))],
		ScalarType::Duration,
	));
	let bytes = encode_result_sets(from_ref(&data), &EncodeOptions::default()).unwrap();
	let decoded = decode_result_sets(&bytes).unwrap();
	assert_same_cells(&view(&data), &view(&decoded[0]));
	assert_eq!(view(&decoded[0]).get_type(), digest_type(ScalarType::Duration, ACCURACY));
}

#[test]
fn a_decoded_result_set_renders_a_digest_as_its_count() {
	// Rendering must show the count only, never the raw buckets.
	let data = digest_column(vec![Some(float_digest(&[1.0, 2.0, 3.0])), None], ScalarType::Float64);
	let bytes = encode_result_sets(&[result_set(data)], &EncodeOptions::default()).unwrap();
	let rendered = decode_result_sets(&bytes).unwrap()[0].to_string();
	assert!(rendered.contains("digest(n: 3)"), "rendered result set lacks the digest count:\n{rendered}");
	assert!(rendered.contains("none"), "rendered result set lacks the none row:\n{rendered}");
}

#[test]
fn result_set_decode_rejects_a_row_digest_whose_params_differ_from_the_column() {
	// A row digest with another accuracy would merge wrongly later, so decode must refuse it.
	let data = digest_column(vec![Some(float_digest(&[1.0]))], ScalarType::Float64);
	let mut bytes = encode_result_sets(&[result_set(data)], &EncodeOptions::default()).unwrap();
	let column_params = [3, 0x10, 0x27, 0, 0];
	let at = find(&bytes, &column_params);
	assert_eq!(at.len(), 1, "column params must appear exactly once in the result set");
	bytes[at[0] + 1..at[0] + 5].copy_from_slice(&20_000u32.to_le_bytes());
	assert!(decode_result_sets(&bytes).is_err(), "a mismatched row digest was accepted");
}

#[test]
fn result_set_decode_rejects_digest_column_params_that_are_not_a_valid_digest_type() {
	let data = digest_column(vec![Some(float_digest(&[1.0]))], ScalarType::Float64);
	let mut bytes = encode_result_sets(&[result_set(data)], &EncodeOptions::default()).unwrap();
	let at = find(&bytes, &[3, 0x10, 0x27, 0, 0]);
	assert_eq!(at.len(), 1);
	// Inner kind 9 is utf8, which a digest cannot hold.
	bytes[at[0]] = 9;
	assert!(decode_result_sets(&bytes).is_err(), "a utf8 digest column was accepted");
}

#[test]
fn json_round_trip_keeps_digests_nones_and_column_params() {
	let data = result_set(digest_column(sample_rows(), ScalarType::Float64));
	let json = result_sets_to_json(from_ref(&data)).unwrap();
	let decoded = result_sets_from_json(&json).unwrap();
	let column = view(&decoded[0]);
	assert_same_cells(&view(&data), &column);
	assert_eq!(column.get_type(), view(&data).get_type());
}

#[test]
fn json_wire_type_names_digest_with_inner_type_and_accuracy() {
	let ty = digest_type(ScalarType::Duration, ACCURACY);
	let rendered = to_json(&TypeSpec::bare(ty.clone()));
	assert_eq!(rendered, json!({"id": "Digest", "underlying": {"id": "Duration"}, "accuracy": 10000}));
	assert_eq!(from_json(&rendered), Ok(TypeSpec::bare(ty)));

	let option = TypeSpec::optional(digest_type(ScalarType::Int32, 1_000));
	assert_eq!(from_json(&to_json(&option)), Ok(option));
}

#[test]
fn json_wire_type_rejects_a_digest_without_valid_params() {
	// Without accuracy the reader cannot rebuild the type, so it must fail rather than guess one.
	assert!(from_json(&json!({"id": "Digest", "underlying": {"id": "Float64"}})).is_err());
	assert!(from_json(&json!({"id": "Digest", "underlying": {"id": "Float64"}, "accuracy": -1})).is_err());
	assert!(from_json(&json!({"id": "Digest", "underlying": {"id": "Float64"}, "accuracy": 5_000_000_000u64}))
		.is_err());
	assert!(from_json(&json!({"id": "Digest", "underlying": {"id": "Utf8"}, "accuracy": 10000})).is_err());
	assert!(from_json(&json!({"id": "Digest", "underlying": {"id": "Float64"}, "accuracy": 500_000})).is_err());
}

#[test]
fn key_serializer_returns_an_error_for_a_digest_instead_of_panicking() {
	// A digest has no order, so it must never become part of a key.
	let mut serializer = KeySerializer::new();
	let err = serializer.try_extend_value(&Value::Digest(Box::new(float_digest(&[1.0])))).err().unwrap();
	assert_eq!(err.diagnostic().code, "SERDE_003");

	let mut serializer = KeySerializer::new();
	let none = Value::none_of(digest_type(ScalarType::Float64, ACCURACY));
	let err = serializer.try_extend_value(&none).err().unwrap();
	assert_eq!(err.diagnostic().code, "SERDE_003");

	let mut serializer = KeySerializer::new();
	let nested = Value::list_literal(vec![Value::Int32(1), Value::Digest(Box::new(float_digest(&[1.0])))]);
	assert!(serializer.try_extend_value(&nested).is_err(), "a digest inside a list reached the key");
}
