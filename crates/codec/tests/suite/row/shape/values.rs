// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{f32::consts::PI, f64::consts::E};

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape};
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_value::value::{
	Value,
	blob::Blob,
	constraint::TypeConstraint,
	date::Date,
	datetime::DateTime,
	dictionary::{DictionaryEntryId, DictionaryId},
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::{ValueType, type_spec::TypeSpec},
};

fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
	let mock = MockClock::from_millis(1000);
	let clock = Clock::Mock(mock.clone());
	let rng = Rng::seeded(42);
	(mock, clock, rng)
}

#[test]
fn test_set_utf8_with_dynamic_content() {
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Utf8, ValueType::Int32, ValueType::Utf8]);
	let mut row = shape.allocate_pod();

	let value1 = Value::Utf8("hello".to_string());
	let value2 = Value::Int32(42);
	let value3 = Value::Utf8("world".to_string());

	shape.set_value(&mut row, 0, &value1).expect("test row value must encode");
	shape.set_value(&mut row, 1, &value2).expect("test row value must encode");
	shape.set_value(&mut row, 2, &value3).expect("test row value must encode");

	assert_eq!(shape.get_utf8(&row, 0), "hello");
	assert_eq!(shape.get::<i32>(&row, 1), 42);
	assert_eq!(shape.get_utf8(&row, 2), "world");
}

#[test]
fn test_set_values_with_mixed_dynamic_content() {
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[ValueType::Bool, ValueType::Utf8, ValueType::Float32, ValueType::Utf8, ValueType::Int16],
	);
	let mut row = shape.allocate_pod();

	let values = vec![
		Value::Bool(true),
		Value::Utf8("first_string".to_string()),
		Value::Float32(OrderedF32::try_from(PI).unwrap()),
		Value::Utf8("second_string".to_string()),
		Value::Int16(-100),
	];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	assert!(shape.get::<bool>(&row, 0));
	assert_eq!(shape.get_utf8(&row, 1), "first_string");
	assert_eq!(shape.get::<f32>(&row, 2), PI);
	assert_eq!(shape.get_utf8(&row, 3), "second_string");
	assert_eq!(shape.get::<i16>(&row, 4), -100);
}

#[test]
fn test_set_with_empty_and_large_utf8() {
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Utf8, ValueType::Utf8, ValueType::Utf8]);
	let mut row = shape.allocate_pod();

	let large_string = "X".repeat(2000);
	let values =
		vec![Value::Utf8("".to_string()), Value::Utf8(large_string.clone()), Value::Utf8("small".to_string())];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	assert_eq!(shape.get_utf8(&row, 0), "");
	assert_eq!(shape.get_utf8(&row, 1), large_string);
	assert_eq!(shape.get_utf8(&row, 2), "small");
	assert_eq!(shape.dynamic_section_size(&row), 2005); // 0 + 2000 + 5
}

#[test]
fn test_get_from_dynamic_content() {
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Utf8, ValueType::Int64, ValueType::Utf8]);
	let mut row = shape.allocate_pod();

	shape.set_utf8(&mut row, 0, "test_string");
	shape.set::<i64>(&mut row, 1, 9876543210i64);
	shape.set_utf8(&mut row, 2, "another_string");

	let value0 = shape.get_value(&row, 0);
	let value1 = shape.get_value(&row, 1);
	let value2 = shape.get_value(&row, 2);

	match value0 {
		Value::Utf8(s) => assert_eq!(s, "test_string"),
		_ => panic!("Expected UTF8 value"),
	}

	match value1 {
		Value::Int64(i) => assert_eq!(i, 9876543210),
		_ => panic!("Expected Int64 value"),
	}

	match value2 {
		Value::Utf8(s) => assert_eq!(s, "another_string"),
		_ => panic!("Expected UTF8 value"),
	}
}

#[test]
fn test_set_none_with_utf8_fields() {
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Utf8, ValueType::Bool, ValueType::Utf8]);
	let mut row = shape.allocate_pod();

	shape.set_value(&mut row, 0, &Value::Utf8("hello".to_string())).expect("test row value must encode");
	shape.set_value(&mut row, 1, &Value::Bool(true)).expect("test row value must encode");
	shape.set_value(&mut row, 2, &Value::Utf8("world".to_string())).expect("test row value must encode");

	assert!(row.is_defined(0));
	assert!(row.is_defined(1));
	assert!(row.is_defined(2));

	shape.set_value(&mut row, 0, &Value::none()).expect("test row value must encode");
	shape.set_value(&mut row, 2, &Value::none()).expect("test row value must encode");

	assert!(!row.is_defined(0));
	assert!(row.is_defined(1));
	assert!(!row.is_defined(2));

	assert!(shape.get::<bool>(&row, 1));
}

#[test]
fn test_get_all_types_including_utf8() {
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[
			ValueType::Bool,
			ValueType::Int8,
			ValueType::Int16,
			ValueType::Int32,
			ValueType::Int64,
			ValueType::Uint8,
			ValueType::Uint16,
			ValueType::Uint32,
			ValueType::Uint64,
			ValueType::Float32,
			ValueType::Float64,
			ValueType::Utf8,
		],
	);
	let mut row = shape.allocate_pod();

	shape.set::<bool>(&mut row, 0, true);
	shape.set::<i8>(&mut row, 1, -42i8);
	shape.set::<i16>(&mut row, 2, -1000i16);
	shape.set::<i32>(&mut row, 3, -50000i32);
	shape.set::<i64>(&mut row, 4, -3000000000i64);
	shape.set::<u8>(&mut row, 5, 200u8);
	shape.set::<u16>(&mut row, 6, 50000u16);
	shape.set::<u32>(&mut row, 7, 3000000000u32);
	shape.set::<u64>(&mut row, 8, 15000000000000000000u64);
	shape.set::<f32>(&mut row, 9, 2.5f32);
	shape.set::<f64>(&mut row, 10, 123.456789f64);
	shape.set_utf8(&mut row, 11, "dynamic_string");

	let values: Vec<Value> = (0..12).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(values[0], Value::Bool(true));
	assert_eq!(values[1], Value::Int8(-42));
	assert_eq!(values[2], Value::Int16(-1000));
	assert_eq!(values[3], Value::Int32(-50000));
	assert_eq!(values[4], Value::Int64(-3000000000));
	assert_eq!(values[5], Value::Uint8(200));
	assert_eq!(values[6], Value::Uint16(50000));
	assert_eq!(values[7], Value::Uint32(3000000000));
	assert_eq!(values[8], Value::Uint64(15000000000000000000));
	assert_eq!(values[9], Value::Float32(OrderedF32::try_from(2.5f32).unwrap()));
	assert_eq!(values[10], Value::Float64(OrderedF64::try_from(123.456789f64).unwrap()));
	assert_eq!(values[11], Value::Utf8("dynamic_string".to_string()));
}

#[test]
fn test_set_values_sparse_with_utf8() {
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[ValueType::Utf8, ValueType::Utf8, ValueType::Utf8, ValueType::Utf8],
	);
	let mut row = shape.allocate_pod();

	let values =
		vec![Value::Utf8("first".to_string()), Value::none(), Value::Utf8("third".to_string()), Value::none()];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	assert!(row.is_defined(0));
	assert!(!row.is_defined(1));
	assert!(row.is_defined(2));
	assert!(!row.is_defined(3));

	assert_eq!(shape.get_utf8(&row, 0), "first");
	assert_eq!(shape.get_utf8(&row, 2), "third");
}

#[test]
fn test_set_values_unicode_strings() {
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Utf8, ValueType::Int32, ValueType::Utf8]);
	let mut row = shape.allocate_pod();

	let values = vec![Value::Utf8("🎉🚀✨".to_string()), Value::Int32(123), Value::Utf8("Hello 世界".to_string())];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	assert_eq!(shape.get_utf8(&row, 0), "🎉🚀✨");
	assert_eq!(shape.get::<i32>(&row, 1), 123);
	assert_eq!(shape.get_utf8(&row, 2), "Hello 世界");
}

#[test]
fn test_static_fields_only_no_dynamic_with_values() {
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Bool, ValueType::Int32, ValueType::Float64]);
	let mut row = shape.allocate_pod();

	let values = vec![Value::Bool(false), Value::Int32(999), Value::Float64(OrderedF64::try_from(E).unwrap())];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	// An all-static row must not allocate a dynamic section at all.
	assert_eq!(shape.dynamic_section_size(&row), 0);
	assert_eq!(row.len(), shape.total_static_size());

	assert!(!shape.get::<bool>(&row, 0));
	assert_eq!(shape.get::<i32>(&row, 1), 999);
	assert_eq!(shape.get::<f64>(&row, 2), E);
}

#[test]
fn test_temporal_types_roundtrip() {
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[ValueType::Date, ValueType::DateTime, ValueType::Time, ValueType::Duration],
	);
	let mut row = shape.allocate_pod();

	let original_values = vec![
		Value::Date(Date::new(2025, 7, 15).unwrap()),
		Value::DateTime(DateTime::from_ymd_hms(2025, 7, 15, 14, 30, 45).unwrap()),
		Value::Time(Time::new(14, 30, 45, 123456789).unwrap()),
		Value::duration_seconds(3600),
	];

	shape.set_values(&mut row, &original_values).expect("test row value must encode");

	let retrieved_values: Vec<Value> = (0..4).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values, original_values);
}

#[test]
fn test_temporal_types_with_undefined() {
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[ValueType::Date, ValueType::DateTime, ValueType::Time, ValueType::Duration],
	);
	let mut row = shape.allocate_pod();

	let values = vec![
		Value::Date(Date::new(2000, 1, 1).unwrap()),
		Value::none(),
		Value::Time(Time::default()),
		Value::none(),
	];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	assert!(row.is_defined(0));
	assert!(!row.is_defined(1));
	assert!(row.is_defined(2));
	assert!(!row.is_defined(3));

	let retrieved_values: Vec<Value> = (0..4).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values[0], values[0]);
	assert_eq!(retrieved_values[1], Value::none_of(ValueType::DateTime));
	assert_eq!(retrieved_values[2], values[2]);
	assert_eq!(retrieved_values[3], Value::none_of(ValueType::Duration));
}

#[test]
fn test_mixed_temporal_and_regular_types() {
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[
			ValueType::Bool,
			ValueType::Date,
			ValueType::Utf8,
			ValueType::DateTime,
			ValueType::Int32,
			ValueType::Time,
			ValueType::Duration,
		],
	);
	let mut row = shape.allocate_pod();

	let values = vec![
		Value::Bool(true),
		Value::Date(Date::new(1985, 10, 26).unwrap()),
		Value::Utf8("time travel".to_string()),
		Value::DateTime(DateTime::new(2015, 10, 21, 16, 29, 0, 0).unwrap()),
		Value::Int32(88),
		Value::Time(Time::new(12, 0, 0, 0).unwrap()),
		Value::duration_minutes(30),
	];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	let retrieved_values: Vec<Value> = (0..7).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values, values);
}

#[test]
fn test_roundtrip_with_dynamic_content() {
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[ValueType::Utf8, ValueType::Int16, ValueType::Utf8, ValueType::Float32],
	);
	let mut row = shape.allocate_pod();

	let original_values = vec![
		Value::Utf8("roundtrip_test".to_string()),
		Value::Int16(32000),
		Value::Utf8("".to_string()),
		Value::Float32(OrderedF32::try_from(1.5f32).unwrap()),
	];

	shape.set_values(&mut row, &original_values).expect("test row value must encode");

	let retrieved_values: Vec<Value> = (0..4).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values, original_values);
}

#[test]
fn test_blob_roundtrip() {
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Blob, ValueType::Int32, ValueType::Blob]);
	let mut row = shape.allocate_pod();

	let blob1 = Blob::new(vec![0xDE, 0xAD, 0xBE, 0xEF]);
	let blob2 = Blob::new(vec![]);
	let values = vec![Value::Blob(blob1.clone()), Value::Int32(42), Value::Blob(blob2.clone())];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	let retrieved_values: Vec<Value> = (0..3).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values, values);

	match &retrieved_values[0] {
		Value::Blob(b) => assert_eq!(b.as_bytes(), &[0xDE, 0xAD, 0xBE, 0xEF]),
		_ => panic!("Expected Blob value"),
	}

	match &retrieved_values[2] {
		Value::Blob(b) => assert!(b.is_empty()),
		_ => panic!("Expected Blob value"),
	}
}

#[test]
fn test_blob_with_undefined() {
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Blob, ValueType::Blob, ValueType::Blob]);
	let mut row = shape.allocate_pod();

	let values = vec![
		Value::Blob(Blob::new(vec![0x00, 0x01, 0x02])),
		Value::none(),
		Value::Blob(Blob::new(vec![0xFF, 0xFE])),
	];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	assert!(row.is_defined(0));
	assert!(!row.is_defined(1));
	assert!(row.is_defined(2));

	let retrieved_values: Vec<Value> = (0..3).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values[0], values[0]);
	assert_eq!(retrieved_values[1], Value::none_of(ValueType::Blob));
	assert_eq!(retrieved_values[2], values[2]);
}

#[test]
fn test_uuid_roundtrip() {
	let (_, clock, rng) = test_clock_and_rng();
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Uuid4, ValueType::Uuid7, ValueType::Int32]);
	let mut row = shape.allocate_pod();

	let uuid4 = Uuid4::generate();
	let uuid7 = Uuid7::generate(&clock, &rng);
	let values = vec![Value::Uuid4(uuid4), Value::Uuid7(uuid7), Value::Int32(123)];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	let retrieved_values: Vec<Value> = (0..3).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values, values);
}

#[test]
fn test_uuid_with_undefined() {
	let (_, clock, rng) = test_clock_and_rng();
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Uuid4, ValueType::Uuid7]);
	let mut row = shape.allocate_pod();

	let values = vec![Value::none(), Value::Uuid7(Uuid7::generate(&clock, &rng))];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	assert!(!row.is_defined(0));
	assert!(row.is_defined(1));

	let retrieved_values: Vec<Value> = (0..2).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values[0], Value::none_of(ValueType::Uuid4));
	assert_eq!(retrieved_values[1], values[1]);
}

#[test]
fn test_mixed_blob_row_number_uuid_types() {
	let (_, clock, rng) = test_clock_and_rng();
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[
			ValueType::Blob,
			ValueType::Int128,
			ValueType::Uuid4,
			ValueType::Utf8,
			ValueType::Uuid7,
			ValueType::Int32,
		],
	);
	let mut row = shape.allocate_pod();

	let values = vec![
		Value::Blob(Blob::new(vec![0xCA, 0xFE, 0xBA, 0xBE])),
		Value::Int128(42424242i128),
		Value::Uuid4(Uuid4::generate()),
		Value::Utf8("mixed types test".to_string()),
		Value::Uuid7(Uuid7::generate(&clock, &rng)),
		Value::Int32(-999),
	];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	let retrieved_values: Vec<Value> = (0..6).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values, values);

	assert!(shape.dynamic_section_size(&row) > 0);
}

#[test]
fn test_all_types_comprehensive() {
	let (_, clock, rng) = test_clock_and_rng();

	let shape = RowShape::testing(
		RowFamily::Pod,
		&[
			ValueType::Bool,
			ValueType::Int8,
			ValueType::Int16,
			ValueType::Int32,
			ValueType::Int64,
			ValueType::Int128,
			ValueType::Uint8,
			ValueType::Uint16,
			ValueType::Uint32,
			ValueType::Uint64,
			ValueType::Uint128,
			ValueType::Float32,
			ValueType::Float64,
			ValueType::Utf8,
			ValueType::Date,
			ValueType::DateTime,
			ValueType::Time,
			ValueType::Duration,
			ValueType::Uuid4,
			ValueType::Uuid7,
			ValueType::Blob,
		],
	);
	let mut row = shape.allocate_pod();

	let values = vec![
		Value::Bool(true),
		Value::Int8(-128),
		Value::Int16(-32768),
		Value::Int32(-2147483648),
		Value::Int64(-9223372036854775808),
		Value::Int128(-170141183460469231731687303715884105728),
		Value::Uint8(255),
		Value::Uint16(65535),
		Value::Uint32(4294967295),
		Value::Uint64(18446744073709551615),
		Value::Uint128(340282366920938463463374607431768211455),
		Value::Float32(OrderedF32::try_from(PI).unwrap()),
		Value::Float64(OrderedF64::try_from(E).unwrap()),
		Value::Utf8("comprehensive test".to_string()),
		Value::Date(Date::new(2025, 12, 31).unwrap()),
		Value::DateTime(DateTime::new(2025, 1, 1, 0, 0, 0, 0).unwrap()),
		Value::Time(Time::new(23, 59, 59, 999999999).unwrap()),
		Value::duration_hours(24),
		Value::Uuid4(Uuid4::generate()),
		Value::Uuid7(Uuid7::generate(&clock, &rng)),
		Value::Blob(Blob::new(vec![
			0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF,
		])),
	];

	shape.set_values(&mut row, &values).expect("test row value must encode");

	let retrieved_values: Vec<Value> = (0..21).map(|i| shape.get_value(&row, i)).collect();

	assert_eq!(retrieved_values, values);

	for i in 0..21 {
		assert!(row.is_defined(i), "Field {} should be defined", i);
	}
}

#[test]
fn test_dictionary_id_roundtrip_u32() {
	let constraint = TypeConstraint::dictionary(
		DictionaryId::from(42u64),
		ValueType::Uint32,
		TypeSpec::bare(ValueType::Utf8),
	);
	let shape = RowShape::new(RowFamily::Table, vec![RowShapeField::new("status", constraint)]);

	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	let entry = DictionaryEntryId::U32(7);
	shape.set_value(&mut row, 0, &Value::dictionary_id(entry, TypeSpec::bare(ValueType::Utf8)))
		.expect("test row value must encode");

	assert!(row.is_defined(0));
	let retrieved = shape.get_value(&row, 0);
	assert_eq!(retrieved, Value::dictionary_id(DictionaryEntryId::U32(7), TypeSpec::bare(ValueType::Utf8)));
}

#[test]
fn test_dictionary_id_roundtrip_u16() {
	let constraint = TypeConstraint::dictionary(
		DictionaryId::from(10u64),
		ValueType::Uint16,
		TypeSpec::bare(ValueType::Utf8),
	);
	let shape = RowShape::new(RowFamily::Table, vec![RowShapeField::new("category", constraint)]);

	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	let entry = DictionaryEntryId::U16(500);
	shape.set_value(&mut row, 0, &Value::dictionary_id(entry, TypeSpec::bare(ValueType::Utf8)))
		.expect("test row value must encode");

	assert!(row.is_defined(0));
	let retrieved = shape.get_value(&row, 0);
	assert_eq!(retrieved, Value::dictionary_id(DictionaryEntryId::U16(500), TypeSpec::bare(ValueType::Utf8)));
}

#[test]
fn test_dictionary_id_roundtrip_u64() {
	let constraint = TypeConstraint::dictionary(
		DictionaryId::from(99u64),
		ValueType::Uint64,
		TypeSpec::bare(ValueType::Utf8),
	);
	let shape = RowShape::new(RowFamily::Table, vec![RowShapeField::new("tag", constraint)]);

	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	let entry = DictionaryEntryId::U64(123456789);
	shape.set_value(&mut row, 0, &Value::dictionary_id(entry, TypeSpec::bare(ValueType::Utf8)))
		.expect("test row value must encode");

	assert!(row.is_defined(0));
	let retrieved = shape.get_value(&row, 0);
	assert_eq!(retrieved, Value::dictionary_id(DictionaryEntryId::U64(123456789), TypeSpec::bare(ValueType::Utf8)));
}

#[test]
fn test_dictionary_id_with_undefined() {
	let constraint = TypeConstraint::dictionary(
		DictionaryId::from(1u64),
		ValueType::Uint32,
		TypeSpec::bare(ValueType::Utf8),
	);
	let shape = RowShape::new(
		RowFamily::Table,
		vec![RowShapeField::new("dict_col", constraint), RowShapeField::of("int_col", ValueType::Int32)],
	);

	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_value(&mut row, 0, &Value::none()).expect("test row value must encode");
	shape.set_value(&mut row, 1, &Value::Int32(42)).expect("test row value must encode");

	assert!(!row.is_defined(0));
	assert!(row.is_defined(1));

	assert_eq!(shape.get_value(&row, 0), Value::none_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))));
	assert_eq!(shape.get_value(&row, 1), Value::Int32(42));
}

#[test]
fn test_dictionary_id_mixed_with_other_types() {
	let dict_constraint = TypeConstraint::dictionary(
		DictionaryId::from(5u64),
		ValueType::Uint32,
		TypeSpec::bare(ValueType::Utf8),
	);
	let shape = RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::of("id", ValueType::Int32),
			RowShapeField::new("status", dict_constraint),
			RowShapeField::of("name", ValueType::Utf8),
		],
	);

	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	let values = vec![
		Value::Int32(100),
		Value::dictionary_id(DictionaryEntryId::U32(3), TypeSpec::bare(ValueType::Utf8)),
		Value::Utf8("test".to_string()),
	];
	shape.set_values(&mut row, &values).expect("test row value must encode");

	let retrieved: Vec<Value> = (0..3).map(|i| shape.get_value(&row, i)).collect();
	assert_eq!(retrieved, values);
}

#[test]
fn test_any_field_stores_wrapped_none_duration() {
	// Config values are stored wrapped in Value::any even when the value is itself a none,
	// so the Any encoding must keep both the wrapper and the none's inner type.
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Any]);
	let mut row = shape.allocate_pod();

	shape.set_value(&mut row, 0, &Value::any(Value::none_of(ValueType::Duration)))
		.expect("test row value must encode");

	assert!(row.is_defined(0), "the field holds a stored Any value, not an absent one");
	match shape.get_value(&row, 0) {
		Value::Any(inner) => match *inner {
			Value::None {
				inner,
			} => assert_eq!(inner, ValueType::Duration),
			other => panic!("expected Value::None inside Any, got {other:?}"),
		},
		other => panic!("expected Value::Any, got {other:?}"),
	}
}

#[test]
fn a_bare_typed_none_in_an_any_field_reads_back_bare_with_its_type() {
	// An Any slot keeps a none's own inner type, and a bare none must not come back wrapped.
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Any]);
	let mut row = shape.allocate_pod();

	shape.set_value(&mut row, 0, &Value::none_of(ValueType::Int32)).expect("test row value must encode");

	assert_eq!(shape.get_value(&row, 0), Value::none_of(ValueType::Int32));
}

#[test]
fn a_plain_none_in_an_any_field_stays_an_absent_value() {
	// A plain none carries no type to keep, so it must stay a cleared slot, not a stored payload.
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Any]);
	let mut row = shape.allocate_pod();

	shape.set_value(&mut row, 0, &Value::none()).expect("test row value must encode");

	assert!(!row.is_defined(0));
	assert_eq!(shape.get_value(&row, 0), Value::none());
}

#[test]
fn test_negative_zero_float_reads_back_as_positive_zero() {
	// A row must never hand out -0.0, otherwise equal values get different sort and hash keys.
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Float32, ValueType::Float64]);
	let mut row = shape.allocate_pod();

	shape.set::<f32>(&mut row, 0, -0.0f32);
	shape.set::<f64>(&mut row, 1, -0.0f64);

	match shape.get_value(&row, 0) {
		Value::Float32(v) => assert_eq!(v.value().to_bits(), 0.0f32.to_bits()),
		other => panic!("expected Value::Float32, got {other:?}"),
	}
	match shape.get_value(&row, 1) {
		Value::Float64(v) => assert_eq!(v.value().to_bits(), 0.0f64.to_bits()),
		other => panic!("expected Value::Float64, got {other:?}"),
	}
}

#[test]
fn test_nan_float_reads_back_as_none() {
	// A row must never hand out NaN, otherwise a value would not equal itself.
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Float32, ValueType::Float64]);
	let mut row = shape.allocate_pod();

	shape.set::<f32>(&mut row, 0, f32::NAN);
	shape.set::<f64>(&mut row, 1, f64::NAN);

	assert!(matches!(shape.get_value(&row, 0), Value::None { .. }), "f32 NaN must read as none");
	assert!(matches!(shape.get_value(&row, 1), Value::None { .. }), "f64 NaN must read as none");
}

#[test]
fn test_undefined_and_nan_cells_read_as_none_of_their_column_type() {
	// A none read from a typed column must carry that type, otherwise it disagrees with the row view and wire
	// decode.
	let shape = RowShape::testing(
		RowFamily::Pod,
		&[ValueType::Int32, ValueType::Utf8, ValueType::Float32, ValueType::Float64, ValueType::Any],
	);
	let mut row = shape.allocate_pod();
	shape.set_none(&mut row, 0);
	shape.set_none(&mut row, 1);
	shape.set::<f32>(&mut row, 2, f32::NAN);
	shape.set::<f64>(&mut row, 3, f64::NAN);
	shape.set_none(&mut row, 4);
	assert_eq!(shape.get_value(&row, 0), Value::none_of(ValueType::Int32));
	assert_eq!(shape.get_value(&row, 1), Value::none_of(ValueType::Utf8));
	assert_eq!(shape.get_value(&row, 2), Value::none_of(ValueType::Float32));
	assert_eq!(shape.get_value(&row, 3), Value::none_of(ValueType::Float64));
	assert_eq!(shape.get_value(&row, 4), Value::none());
}
