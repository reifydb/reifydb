// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ::uuid::Uuid as StdUuid;
use arrow_buffer::i256;
use postcard::to_allocvec;

use super::*;
use crate::value::{
	blob::Blob,
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::DictionaryEntryId,
	digest::Digest,
	duration::Duration,
	identity::IdentityId,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	uuid::{Uuid4, Uuid7},
};

fn digest() -> Digest {
	let mut digest = Digest::new(ValueType::Float64, 10_000).unwrap();
	for value in [1.0, 2.5, -4.0] {
		digest.add_value(&Value::float64(value)).unwrap();
	}
	digest
}

fn every_variant() -> Vec<Value> {
	vec![
		Value::Bool(true),
		Value::Float32(OrderedF32::try_from(1.5f32).unwrap()),
		Value::Float64(OrderedF64::try_from(-0.0f64).unwrap()),
		Value::Int8(-8),
		Value::Int16(-1_600),
		Value::Int32(-320_000),
		Value::Int64(-64_000_000_000),
		Value::Int128(i128::MIN),
		Value::Utf8("state".to_string()),
		Value::Uint8(8),
		Value::Uint16(1_600),
		Value::Uint32(320_000),
		Value::Uint64(64_000_000_000),
		Value::Uint128(u128::MAX),
		Value::Date(Date::new(2026, 7, 20).unwrap()),
		Value::DateTime(DateTime::new(2026, 7, 20, 12, 34, 56, 789).unwrap()),
		Value::Time(Time::new(23, 59, 59, 1).unwrap()),
		Value::Duration(Duration::new(1, 2, 3).unwrap()),
		Value::IdentityId(IdentityId(Uuid7(StdUuid::from_bytes([
			0x01, 0x8F, 0x2A, 0x3B, 0x4C, 0x5D, 0x70, 0x07, 0x80, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07,
		])))),
		Value::Uuid4(Uuid4(StdUuid::from_u128(4))),
		Value::Uuid7(Uuid7(StdUuid::from_u128(77))),
		Value::Blob(Blob::new(vec![1, 2, 3])),
		Value::Decimal(Decimal::from_parts(i256::from_i128(150), 2).unwrap()),
		Value::Any(Box::new(Value::Bool(false))),
		Value::DictionaryId(DictionaryEntryId::U16(u128::MAX)),
		Value::Type(ValueType::Record(vec![("k".to_string(), ValueType::Int32)])),
		Value::List(vec![Value::Int32(1), Value::none_of(ValueType::Int32)]),
		Value::Record(vec![("k".to_string(), Value::Int64(9))]),
		Value::Tuple(vec![Value::Bool(true), Value::none()]),
		Value::Digest(Box::new(digest())),
	]
}

#[test]
fn every_value_variant_comes_back_from_its_row_exactly() {
	let cells = every_variant();
	let array = any_array(&cells);
	assert!(array.logical_nulls().is_none());
	for (index, value) in cells.iter().enumerate() {
		let back = get(&array, index).unwrap();
		assert_eq!(&back, value);
		assert_eq!(to_allocvec(&back).unwrap(), to_allocvec(value).unwrap(), "row {index}");
	}
}

#[test]
fn get_value_wraps_rows_unless_the_column_is_a_list_or_a_record() {
	let list = Value::List(vec![Value::Int32(1)]);
	let array = any_array([list.clone()]);
	assert_eq!(get_value(&array, None, 0), Value::Any(Box::new(list.clone())));
	assert_eq!(get_value(&array, Some(&ValueType::Any), 0), Value::Any(Box::new(list.clone())));
	assert_eq!(get_value(&array, Some(&ValueType::List(Box::new(ValueType::Int32))), 0), list);
	let record = Value::Record(vec![("a".to_string(), Value::Int32(1))]);
	let record_type = ValueType::Record(vec![("a".to_string(), ValueType::Int32)]);
	assert_eq!(get_value(&any_array([record.clone()]), Some(&record_type), 0), record);
	assert_eq!(get_value(&array, None, 1), Value::none());
}

#[test]
fn a_wrapped_row_stays_wrapped() {
	let wrapped = Value::Any(Box::new(Value::Int32(3)));
	let array = any_array([wrapped.clone()]);
	assert_eq!(get(&array, 0), Some(wrapped.clone()));
	assert_eq!(get_value(&array, None, 0), Value::Any(Box::new(wrapped)));
}

#[test]
fn reorder_with_an_out_of_range_row_fails() {
	let error = reorder(&any_array([Value::Int32(1)]), &[3, 0]).unwrap_err();
	assert_eq!(error.diagnostic().message, "row index 3 out of range for a column of 1 rows");
}

#[test]
fn any_columns_are_equal_by_value_not_by_row_bytes() {
	let one_and_a_half = |mantissa: i128, scale: u8| {
		Value::Decimal(Decimal::from_parts(i256::from_i128(mantissa), scale).unwrap())
	};
	assert!(equals(&any_array([one_and_a_half(15, 1)]), &any_array([one_and_a_half(150, 2)])));
	assert!(!equals(&any_array([Value::Int32(1)]), &any_array([Value::Int32(2)])));
	assert!(!equals(&any_array([Value::Int32(1)]), &any_array([Value::Int32(1), Value::Int32(1)])));
}

#[test]
#[should_panic(expected = "empty Any row")]
fn an_empty_any_row_panics_naming_the_type() {
	get(&LargeBinaryArray::from_iter_values([b"".as_slice()]), 0);
}
