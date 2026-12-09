// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Golden byte-stability pins against the fixtures in crates/codec/golden/. A mismatch means the
//! wire format changed, which breaks the TypeScript port and every persisted byte sequence, so it
//! is never a test to regenerate casually. REIFYDB_GOLDEN_WRITE=1 rewrites them deliberately.

use reifydb_routine_abi::value_call::split_batch;
use std::{fs, path::PathBuf, str::FromStr, sync::Arc};

use arrow_array::{ArrayRef, BooleanArray, Int32Array, LargeStringArray, RecordBatch};
use arrow_schema::{FieldRef, Schema};
use reifydb_codec::frame::Frame;
use reifydb_codec::{
	frame::{encode::encode_frames, options::EncodeOptions},
	key::{deserializer::KeyDeserializer, serializer::KeySerializer},
	tag::ValueKind,
	value::encode_value,
};
use reifydb_value::value::{
	Value,
	blob::Blob,
	container::any_array::any_array_optional,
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
	value_type::{ValueType, field::named},
};

fn golden_dir() -> PathBuf {
	PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("golden")
}

fn write_mode() -> bool {
	std::env::var("REIFYDB_GOLDEN_WRITE").is_ok_and(|v| v == "1")
}

fn check_case(rel_path: &str, bytes: &[u8]) {
	let path = golden_dir().join(rel_path);
	if write_mode() {
		fs::create_dir_all(path.parent().unwrap()).unwrap();
		fs::write(&path, bytes).unwrap();
		return;
	}
	let expected = fs::read(&path).unwrap_or_else(|e| {
		panic!("missing golden fixture {rel_path} ({e}); run with REIFYDB_GOLDEN_WRITE=1 to create")
	});
	assert_eq!(
		expected,
		bytes,
		"golden mismatch for {rel_path}: the byte format changed (expected {}, got {})",
		hex_string(&expected),
		hex_string(bytes)
	);
}

fn hex_string(bytes: &[u8]) -> String {
	bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn value_cases() -> Vec<(&'static str, Value)> {
	vec![
		("value/none_any.bin", Value::none()),
		("value/none_duration.bin", Value::none_of(ValueType::Duration)),
		("value/none_option_duration.bin", Value::none_of(ValueType::Option(Box::new(ValueType::Duration)))),
		(
			"value/none_option3_duration.bin",
			Value::none_of(ValueType::Option(Box::new(ValueType::Option(Box::new(ValueType::Option(
				Box::new(ValueType::Duration),
			)))))),
		),
		("value/none_record.bin", Value::none_of(ValueType::Record(vec![("a".to_string(), ValueType::Int32)]))),
		("value/boolean_true.bin", Value::Bool(true)),
		("value/float32.bin", Value::Float32(OrderedF32::try_from(3.5f32).unwrap())),
		("value/float64.bin", Value::Float64(OrderedF64::try_from(-2.25f64).unwrap())),
		("value/int8_min.bin", Value::Int8(i8::MIN)),
		("value/int16.bin", Value::Int16(-2)),
		("value/int32.bin", Value::Int32(42)),
		("value/int64_min.bin", Value::Int64(i64::MIN)),
		("value/int128_max.bin", Value::Int128(i128::MAX)),
		("value/utf8.bin", Value::Utf8("reify".to_string())),
		("value/uint8.bin", Value::Uint8(1)),
		("value/uint16.bin", Value::Uint16(2)),
		("value/uint32.bin", Value::Uint32(4)),
		("value/uint64.bin", Value::Uint64(8)),
		("value/uint128_max.bin", Value::Uint128(u128::MAX)),
		("value/date_epoch.bin", Value::Date(Date::from_days_since_epoch(0).unwrap())),
		("value/datetime.bin", Value::DateTime(DateTime::from_nanos(1_700_000_000_000_000_000))),
		("value/time_noon.bin", Value::Time(Time::from_nanos_since_midnight(43_200_000_000_000).unwrap())),
		("value/duration.bin", Value::Duration(Duration::new(1, 2, 3).unwrap())),
		("value/identity_id.bin", Value::IdentityId(IdentityId::new(Uuid7(uuid::Uuid::from_u128(7))))),
		("value/uuid4_nil.bin", Value::Uuid4(Uuid4(uuid::Uuid::nil()))),
		("value/uuid7.bin", Value::Uuid7(Uuid7(uuid::Uuid::from_u128(0x0123_4567_89ab_cdef)))),
		("value/blob.bin", Value::Blob(Blob::new(vec![0x00, 0xff, 0x7f]))),
		("value/decimal_pi.bin", Value::Decimal(Decimal::from_str("3.14159").unwrap())),
		("value/any_int32.bin", Value::Any(Box::new(Value::Int32(5)))),
		("value/any_none_duration.bin", Value::Any(Box::new(Value::none_of(ValueType::Duration)))),
		("value/dictionary_id_u2.bin", Value::DictionaryId(DictionaryEntryId::U2(300))),
		("value/type_option_int32.bin", Value::Type(ValueType::Option(Box::new(ValueType::Int32)))),
		(
			"value/list_mixed.bin",
			Value::List(vec![
				Value::Int32(1),
				Value::Utf8("two".to_string()),
				Value::none_of(ValueType::Int32),
			]),
		),
		("value/record.bin", Value::Record(vec![("k".to_string(), Value::Bool(false))])),
		("value/tuple.bin", Value::Tuple(vec![Value::Int8(1), Value::Uint8(2)])),
	]
}

#[test]
fn golden_value_codec() {
	for (path, value) in value_cases() {
		let bytes = encode_value(&value).unwrap();
		check_case(path, &bytes);
	}
}

#[test]
fn golden_key_codec() {
	let cases: Vec<(&str, Value)> = vec![
		("key/none_any.bin", Value::none()),
		("key/none_option_duration.bin", Value::none_of(ValueType::Option(Box::new(ValueType::Duration)))),
		("key/boolean_true.bin", Value::Bool(true)),
		("key/int32_positive.bin", Value::Int32(42)),
		("key/int32_negative.bin", Value::Int32(-42)),
		("key/int64_min.bin", Value::Int64(i64::MIN)),
		("key/uint64_max.bin", Value::Uint64(u64::MAX)),
		("key/float64_negative.bin", Value::Float64(OrderedF64::try_from(-1.5).unwrap())),
		("key/utf8_escaped.bin", Value::Utf8("a\u{00}b".to_string())),
		("key/blob_ff.bin", Value::Blob(Blob::new(vec![0xff, 0x00, 0xff]))),
		("key/date.bin", Value::Date(Date::from_days_since_epoch(19_000).unwrap())),
		("key/dictionary_id_u4.bin", Value::DictionaryId(DictionaryEntryId::U4(70_000))),
	];
	for (path, value) in cases {
		let mut ser = KeySerializer::new();
		ser.extend_value(&value);
		check_case(path, ser.finish().as_slice());
	}
}

#[test]
fn golden_rbcf_frames() {
	// A bare Any column can not hold a none, so the anys column must carry its option layer.
	let concrete_columns: Vec<(&str, ValueType, ArrayRef)> = vec![
		("bools", ValueType::Bool, Arc::new(BooleanArray::from(vec![true, false, true]))),
		("ints", ValueType::Int32, Arc::new(Int32Array::from(vec![1, 2, 3]))),
		(
			"texts",
			ValueType::Utf8,
			Arc::new(LargeStringArray::from(vec!["a".to_string(), "bb".to_string(), "ccc".to_string()])),
		),
		(
			"anys",
			ValueType::Option(Box::new(ValueType::Any)),
			Arc::new(any_array_optional([Some(Value::Int32(9)), None, Some(Value::Utf8("x".to_string()))])),
		),
	];
	let (fields, arrays): (Vec<FieldRef>, Vec<ArrayRef>) = concrete_columns
		.into_iter()
		.map(|(name, value_type, array)| named(name, value_type.into(), array))
		.unzip();
	let frame = frame_from_batch(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap());
	let bytes = encode_frames(&[frame], &EncodeOptions::none()).unwrap();
	check_case("frames/plain_mixed.bin", &bytes);
}

#[test]
fn golden_tag_kinds_json() {
	let mut entries: Vec<String> =
		ValueKind::ALL.iter().map(|kind| format!("\t\"{:?}\": {}", kind, kind.byte())).collect();
	entries.sort_by_key(|line| line.split(": ").nth(1).unwrap().parse::<u8>().unwrap());
	let json = format!("{{\n{}\n}}\n", entries.join(",\n"));
	let path = golden_dir().join("tag/kinds.json");
	if write_mode() {
		fs::create_dir_all(path.parent().unwrap()).unwrap();
		fs::write(&path, json.as_bytes()).unwrap();
		return;
	}
	let expected = fs::read_to_string(&path).unwrap_or_else(|e| {
		panic!("missing golden fixture tag/kinds.json ({e}); run with REIFYDB_GOLDEN_WRITE=1 to create")
	});
	assert_eq!(expected, json, "the ValueKind numbering changed");
}

#[test]
fn golden_key_codec_decodes() {
	// The write pin proves bytes out only; without this the read path could drift and no fixture would notice.
	let cases: Vec<(&str, Value)> = vec![
		("key/none_any.bin", Value::none()),
		("key/none_option_duration.bin", Value::none_of(ValueType::Option(Box::new(ValueType::Duration)))),
		("key/boolean_true.bin", Value::Bool(true)),
		("key/int32_positive.bin", Value::Int32(42)),
		("key/int32_negative.bin", Value::Int32(-42)),
		("key/int64_min.bin", Value::Int64(i64::MIN)),
		("key/uint64_max.bin", Value::Uint64(u64::MAX)),
		("key/float64_negative.bin", Value::Float64(OrderedF64::try_from(-1.5).unwrap())),
		("key/utf8_escaped.bin", Value::Utf8("a\u{00}b".to_string())),
		("key/blob_ff.bin", Value::Blob(Blob::new(vec![0xff, 0x00, 0xff]))),
		("key/date.bin", Value::Date(Date::from_days_since_epoch(19_000).unwrap())),
		("key/dictionary_id_u4.bin", Value::DictionaryId(DictionaryEntryId::U4(70_000))),
	];
	for (path, value) in cases {
		let bytes = fs::read(golden_dir().join(path))
			.unwrap_or_else(|e| panic!("missing golden fixture {path} ({e})"));

		let mut de = KeyDeserializer::from_bytes(&bytes);
		let decoded = de.read_value().unwrap_or_else(|e| panic!("golden fixture {path} must decode: {e:?}"));

		assert_eq!(decoded, value, "golden fixture {path} must decode back to the value it was written from");
		assert!(de.is_empty(), "golden fixture {path} must be consumed exactly, with no trailing bytes");
	}
}

fn frame_from_batch(batch: RecordBatch) -> Frame {
	let (layout, rows) = split_batch(&batch).unwrap();
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}
