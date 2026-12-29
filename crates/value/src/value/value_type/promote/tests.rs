// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::{ValueType, type_spec::TypeSpec},
};

#[test]
fn test_promote_bool() {
	let cases = [
		(ValueType::Bool, ValueType::Bool, ValueType::Bool),
		(ValueType::Bool, ValueType::Float32, ValueType::Bool),
		(ValueType::Bool, ValueType::Float64, ValueType::Bool),
		(ValueType::Bool, ValueType::Int8, ValueType::Bool),
		(ValueType::Bool, ValueType::Int16, ValueType::Bool),
		(ValueType::Bool, ValueType::Int32, ValueType::Bool),
		(ValueType::Bool, ValueType::Int64, ValueType::Bool),
		(ValueType::Bool, ValueType::Int128, ValueType::Bool),
		(ValueType::Bool, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Bool, ValueType::Uint8, ValueType::Bool),
		(ValueType::Bool, ValueType::Uint16, ValueType::Bool),
		(ValueType::Bool, ValueType::Uint32, ValueType::Bool),
		(ValueType::Bool, ValueType::Uint64, ValueType::Bool),
		(ValueType::Bool, ValueType::Uint128, ValueType::Bool),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_float32() {
	let cases = [
		(ValueType::Float32, ValueType::Bool, ValueType::Bool),
		(ValueType::Float32, ValueType::Float32, ValueType::Float64),
		(ValueType::Float32, ValueType::Float64, ValueType::Float64),
		(ValueType::Float32, ValueType::Int8, ValueType::Float64),
		(ValueType::Float32, ValueType::Int16, ValueType::Float64),
		(ValueType::Float32, ValueType::Int32, ValueType::Float64),
		(ValueType::Float32, ValueType::Int64, ValueType::Float64),
		(ValueType::Float32, ValueType::Int128, ValueType::Float64),
		(ValueType::Float32, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Float32, ValueType::Uint8, ValueType::Float64),
		(ValueType::Float32, ValueType::Uint16, ValueType::Float64),
		(ValueType::Float32, ValueType::Uint32, ValueType::Float64),
		(ValueType::Float32, ValueType::Uint64, ValueType::Float64),
		(ValueType::Float32, ValueType::Uint128, ValueType::Float64),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_float64() {
	let cases = [
		(ValueType::Float64, ValueType::Bool, ValueType::Bool),
		(ValueType::Float64, ValueType::Float32, ValueType::Float64),
		(ValueType::Float64, ValueType::Float64, ValueType::Float64),
		(ValueType::Float64, ValueType::Int8, ValueType::Float64),
		(ValueType::Float64, ValueType::Int16, ValueType::Float64),
		(ValueType::Float64, ValueType::Int32, ValueType::Float64),
		(ValueType::Float64, ValueType::Int64, ValueType::Float64),
		(ValueType::Float64, ValueType::Int128, ValueType::Float64),
		(ValueType::Float64, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Float64, ValueType::Uint8, ValueType::Float64),
		(ValueType::Float64, ValueType::Uint16, ValueType::Float64),
		(ValueType::Float64, ValueType::Uint32, ValueType::Float64),
		(ValueType::Float64, ValueType::Uint64, ValueType::Float64),
		(ValueType::Float64, ValueType::Uint128, ValueType::Float64),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int8() {
	let cases = [
		(ValueType::Int8, ValueType::Bool, ValueType::Bool),
		(ValueType::Int8, ValueType::Float32, ValueType::Float64),
		(ValueType::Int8, ValueType::Float64, ValueType::Float64),
		(ValueType::Int8, ValueType::Int8, ValueType::Int16),
		(ValueType::Int8, ValueType::Int16, ValueType::Int32),
		(ValueType::Int8, ValueType::Int32, ValueType::Int64),
		(ValueType::Int8, ValueType::Int64, ValueType::Int128),
		(ValueType::Int8, ValueType::Int128, ValueType::Int128),
		(ValueType::Int8, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int8, ValueType::Uint8, ValueType::Int16),
		(ValueType::Int8, ValueType::Uint16, ValueType::Int32),
		(ValueType::Int8, ValueType::Uint32, ValueType::Int64),
		(ValueType::Int8, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int8, ValueType::Uint128, ValueType::Int128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int16() {
	let cases = [
		(ValueType::Int16, ValueType::Bool, ValueType::Bool),
		(ValueType::Int16, ValueType::Float32, ValueType::Float64),
		(ValueType::Int16, ValueType::Float64, ValueType::Float64),
		(ValueType::Int16, ValueType::Int8, ValueType::Int32),
		(ValueType::Int16, ValueType::Int16, ValueType::Int32),
		(ValueType::Int16, ValueType::Int32, ValueType::Int64),
		(ValueType::Int16, ValueType::Int64, ValueType::Int128),
		(ValueType::Int16, ValueType::Int128, ValueType::Int128),
		(ValueType::Int16, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int16, ValueType::Uint8, ValueType::Int32),
		(ValueType::Int16, ValueType::Uint16, ValueType::Int32),
		(ValueType::Int16, ValueType::Uint32, ValueType::Int64),
		(ValueType::Int16, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int16, ValueType::Uint128, ValueType::Int128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int32() {
	let cases = [
		(ValueType::Int32, ValueType::Bool, ValueType::Bool),
		(ValueType::Int32, ValueType::Float32, ValueType::Float64),
		(ValueType::Int32, ValueType::Float64, ValueType::Float64),
		(ValueType::Int32, ValueType::Int8, ValueType::Int64),
		(ValueType::Int32, ValueType::Int16, ValueType::Int64),
		(ValueType::Int32, ValueType::Int32, ValueType::Int64),
		(ValueType::Int32, ValueType::Int64, ValueType::Int128),
		(ValueType::Int32, ValueType::Int128, ValueType::Int128),
		(ValueType::Int32, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int32, ValueType::Uint8, ValueType::Int64),
		(ValueType::Int32, ValueType::Uint16, ValueType::Int64),
		(ValueType::Int32, ValueType::Uint32, ValueType::Int64),
		(ValueType::Int32, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int32, ValueType::Uint128, ValueType::Int128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int64() {
	let cases = [
		(ValueType::Int64, ValueType::Bool, ValueType::Bool),
		(ValueType::Int64, ValueType::Float32, ValueType::Float64),
		(ValueType::Int64, ValueType::Float64, ValueType::Float64),
		(ValueType::Int64, ValueType::Int8, ValueType::Int128),
		(ValueType::Int64, ValueType::Int16, ValueType::Int128),
		(ValueType::Int64, ValueType::Int32, ValueType::Int128),
		(ValueType::Int64, ValueType::Int64, ValueType::Int128),
		(ValueType::Int64, ValueType::Int128, ValueType::Int128),
		(ValueType::Int64, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int64, ValueType::Uint8, ValueType::Int128),
		(ValueType::Int64, ValueType::Uint16, ValueType::Int128),
		(ValueType::Int64, ValueType::Uint32, ValueType::Int128),
		(ValueType::Int64, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int64, ValueType::Uint128, ValueType::Int128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int128() {
	let cases = [
		(ValueType::Int128, ValueType::Bool, ValueType::Bool),
		(ValueType::Int128, ValueType::Float32, ValueType::Float64),
		(ValueType::Int128, ValueType::Float64, ValueType::Float64),
		(ValueType::Int128, ValueType::Int8, ValueType::Int128),
		(ValueType::Int128, ValueType::Int16, ValueType::Int128),
		(ValueType::Int128, ValueType::Int32, ValueType::Int128),
		(ValueType::Int128, ValueType::Int64, ValueType::Int128),
		(ValueType::Int128, ValueType::Int128, ValueType::Int128),
		(ValueType::Int128, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int128, ValueType::Uint8, ValueType::Int128),
		(ValueType::Int128, ValueType::Uint16, ValueType::Int128),
		(ValueType::Int128, ValueType::Uint32, ValueType::Int128),
		(ValueType::Int128, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int128, ValueType::Uint128, ValueType::Int128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_string() {
	let kinds = [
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
	];
	for ty in kinds {
		assert_eq!(ValueType::promote(ValueType::Utf8, ty), ValueType::Utf8);
	}
}

#[test]
fn test_promote_uint8() {
	let cases = [
		(ValueType::Uint8, ValueType::Bool, ValueType::Bool),
		(ValueType::Uint8, ValueType::Float32, ValueType::Float64),
		(ValueType::Uint8, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint8, ValueType::Int8, ValueType::Int16),
		(ValueType::Uint8, ValueType::Int16, ValueType::Int32),
		(ValueType::Uint8, ValueType::Int32, ValueType::Int64),
		(ValueType::Uint8, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint8, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint8, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint8, ValueType::Uint8, ValueType::Uint16),
		(ValueType::Uint8, ValueType::Uint16, ValueType::Uint32),
		(ValueType::Uint8, ValueType::Uint32, ValueType::Uint64),
		(ValueType::Uint8, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint8, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_uint16() {
	let cases = [
		(ValueType::Uint16, ValueType::Bool, ValueType::Bool),
		(ValueType::Uint16, ValueType::Float32, ValueType::Float64),
		(ValueType::Uint16, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint16, ValueType::Int8, ValueType::Int32),
		(ValueType::Uint16, ValueType::Int16, ValueType::Int32),
		(ValueType::Uint16, ValueType::Int32, ValueType::Int64),
		(ValueType::Uint16, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint16, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint16, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint16, ValueType::Uint8, ValueType::Uint32),
		(ValueType::Uint16, ValueType::Uint16, ValueType::Uint32),
		(ValueType::Uint16, ValueType::Uint32, ValueType::Uint64),
		(ValueType::Uint16, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint16, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_uint32() {
	let cases = [
		(ValueType::Uint32, ValueType::Bool, ValueType::Bool),
		(ValueType::Uint32, ValueType::Float32, ValueType::Float64),
		(ValueType::Uint32, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint32, ValueType::Int8, ValueType::Int64),
		(ValueType::Uint32, ValueType::Int16, ValueType::Int64),
		(ValueType::Uint32, ValueType::Int32, ValueType::Int64),
		(ValueType::Uint32, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint32, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint32, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint32, ValueType::Uint8, ValueType::Uint64),
		(ValueType::Uint32, ValueType::Uint16, ValueType::Uint64),
		(ValueType::Uint32, ValueType::Uint32, ValueType::Uint64),
		(ValueType::Uint32, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint32, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_uint64() {
	let cases = [
		(ValueType::Uint64, ValueType::Bool, ValueType::Bool),
		(ValueType::Uint64, ValueType::Float32, ValueType::Float64),
		(ValueType::Uint64, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint64, ValueType::Int8, ValueType::Int128),
		(ValueType::Uint64, ValueType::Int16, ValueType::Int128),
		(ValueType::Uint64, ValueType::Int32, ValueType::Int128),
		(ValueType::Uint64, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint64, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint64, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint64, ValueType::Uint8, ValueType::Uint128),
		(ValueType::Uint64, ValueType::Uint16, ValueType::Uint128),
		(ValueType::Uint64, ValueType::Uint32, ValueType::Uint128),
		(ValueType::Uint64, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint64, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_any_is_absorbing() {
	let kinds = [
		ValueType::Bool,
		ValueType::Float32,
		ValueType::Float64,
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
		ValueType::Utf8,
		ValueType::Date,
		ValueType::DateTime,
		ValueType::Time,
		ValueType::Duration,
		ValueType::Uuid4,
		ValueType::Uuid7,
		ValueType::Blob,
		ValueType::IdentityId,
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
		ValueType::DECIMAL,
		ValueType::Any,
	];
	for ty in kinds {
		assert_eq!(ValueType::promote(ValueType::Any, ty.clone()), ValueType::Any, "Any on left with {:?}", ty);
		assert_eq!(
			ValueType::promote(ty.clone(), ValueType::Any),
			ValueType::Any,
			"Any on right with {:?}",
			ty
		);
	}
}

#[test]
fn test_promote_uint128() {
	let cases = [
		(ValueType::Uint128, ValueType::Bool, ValueType::Bool),
		(ValueType::Uint128, ValueType::Float32, ValueType::Float64),
		(ValueType::Uint128, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint128, ValueType::Int8, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int16, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int32, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint128, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint128, ValueType::Uint8, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint16, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint32, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn promote_to_decimal_takes_the_widest_family_digits_and_scale() {
	// Precision must come from the operands' digits, never a blanket MAX that hides the real width.
	let narrow = ValueType::decimal(Precision::new(10), Scale::new(2));
	let deep = ValueType::decimal(Precision::new(20), Scale::new(5));
	assert_eq!(
		ValueType::promote(narrow.clone(), deep.clone()),
		ValueType::decimal(Precision::new(20), Scale::new(5))
	);
	assert_eq!(ValueType::promote(deep, narrow.clone()), ValueType::decimal(Precision::new(20), Scale::new(5)));
	assert_eq!(
		ValueType::promote(narrow.clone(), ValueType::Int32),
		ValueType::decimal(Precision::new(12), Scale::new(2))
	);
	assert_eq!(
		ValueType::promote(ValueType::Int8, narrow.clone()),
		ValueType::decimal(Precision::new(10), Scale::new(2))
	);
	assert_eq!(
		ValueType::promote(narrow.clone(), ValueType::Uint64),
		ValueType::decimal(Precision::new(22), Scale::new(2))
	);
	assert_eq!(ValueType::promote(ValueType::Float64, narrow), ValueType::decimal(Precision::MAX, Scale::new(10)));
}
