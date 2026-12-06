// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

#[test]
fn test_promote_bool() {
	let cases = [
		(ValueType::Boolean, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Float4, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Float64, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Int1, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Int2, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Int4, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Int64, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Int128, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Boolean, ValueType::Uint1, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Uint2, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Uint4, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Uint64, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Uint128, ValueType::Boolean),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_float4() {
	let cases = [
		(ValueType::Float4, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Float4, ValueType::Float4, ValueType::Float64),
		(ValueType::Float4, ValueType::Float64, ValueType::Float64),
		(ValueType::Float4, ValueType::Int1, ValueType::Float64),
		(ValueType::Float4, ValueType::Int2, ValueType::Float64),
		(ValueType::Float4, ValueType::Int4, ValueType::Float64),
		(ValueType::Float4, ValueType::Int64, ValueType::Float64),
		(ValueType::Float4, ValueType::Int128, ValueType::Float64),
		(ValueType::Float4, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Float4, ValueType::Uint1, ValueType::Float64),
		(ValueType::Float4, ValueType::Uint2, ValueType::Float64),
		(ValueType::Float4, ValueType::Uint4, ValueType::Float64),
		(ValueType::Float4, ValueType::Uint64, ValueType::Float64),
		(ValueType::Float4, ValueType::Uint128, ValueType::Float64),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_float64() {
	let cases = [
		(ValueType::Float64, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Float64, ValueType::Float4, ValueType::Float64),
		(ValueType::Float64, ValueType::Float64, ValueType::Float64),
		(ValueType::Float64, ValueType::Int1, ValueType::Float64),
		(ValueType::Float64, ValueType::Int2, ValueType::Float64),
		(ValueType::Float64, ValueType::Int4, ValueType::Float64),
		(ValueType::Float64, ValueType::Int64, ValueType::Float64),
		(ValueType::Float64, ValueType::Int128, ValueType::Float64),
		(ValueType::Float64, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Float64, ValueType::Uint1, ValueType::Float64),
		(ValueType::Float64, ValueType::Uint2, ValueType::Float64),
		(ValueType::Float64, ValueType::Uint4, ValueType::Float64),
		(ValueType::Float64, ValueType::Uint64, ValueType::Float64),
		(ValueType::Float64, ValueType::Uint128, ValueType::Float64),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int1() {
	let cases = [
		(ValueType::Int1, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Int1, ValueType::Float4, ValueType::Float64),
		(ValueType::Int1, ValueType::Float64, ValueType::Float64),
		(ValueType::Int1, ValueType::Int1, ValueType::Int2),
		(ValueType::Int1, ValueType::Int2, ValueType::Int4),
		(ValueType::Int1, ValueType::Int4, ValueType::Int64),
		(ValueType::Int1, ValueType::Int64, ValueType::Int128),
		(ValueType::Int1, ValueType::Int128, ValueType::Int128),
		(ValueType::Int1, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int1, ValueType::Uint1, ValueType::Int2),
		(ValueType::Int1, ValueType::Uint2, ValueType::Int4),
		(ValueType::Int1, ValueType::Uint4, ValueType::Int64),
		(ValueType::Int1, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int1, ValueType::Uint128, ValueType::Int128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int2() {
	let cases = [
		(ValueType::Int2, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Int2, ValueType::Float4, ValueType::Float64),
		(ValueType::Int2, ValueType::Float64, ValueType::Float64),
		(ValueType::Int2, ValueType::Int1, ValueType::Int4),
		(ValueType::Int2, ValueType::Int2, ValueType::Int4),
		(ValueType::Int2, ValueType::Int4, ValueType::Int64),
		(ValueType::Int2, ValueType::Int64, ValueType::Int128),
		(ValueType::Int2, ValueType::Int128, ValueType::Int128),
		(ValueType::Int2, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int2, ValueType::Uint1, ValueType::Int4),
		(ValueType::Int2, ValueType::Uint2, ValueType::Int4),
		(ValueType::Int2, ValueType::Uint4, ValueType::Int64),
		(ValueType::Int2, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int2, ValueType::Uint128, ValueType::Int128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int4() {
	let cases = [
		(ValueType::Int4, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Int4, ValueType::Float4, ValueType::Float64),
		(ValueType::Int4, ValueType::Float64, ValueType::Float64),
		(ValueType::Int4, ValueType::Int1, ValueType::Int64),
		(ValueType::Int4, ValueType::Int2, ValueType::Int64),
		(ValueType::Int4, ValueType::Int4, ValueType::Int64),
		(ValueType::Int4, ValueType::Int64, ValueType::Int128),
		(ValueType::Int4, ValueType::Int128, ValueType::Int128),
		(ValueType::Int4, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int4, ValueType::Uint1, ValueType::Int64),
		(ValueType::Int4, ValueType::Uint2, ValueType::Int64),
		(ValueType::Int4, ValueType::Uint4, ValueType::Int64),
		(ValueType::Int4, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int4, ValueType::Uint128, ValueType::Int128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_int64() {
	let cases = [
		(ValueType::Int64, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Int64, ValueType::Float4, ValueType::Float64),
		(ValueType::Int64, ValueType::Float64, ValueType::Float64),
		(ValueType::Int64, ValueType::Int1, ValueType::Int128),
		(ValueType::Int64, ValueType::Int2, ValueType::Int128),
		(ValueType::Int64, ValueType::Int4, ValueType::Int128),
		(ValueType::Int64, ValueType::Int64, ValueType::Int128),
		(ValueType::Int64, ValueType::Int128, ValueType::Int128),
		(ValueType::Int64, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int64, ValueType::Uint1, ValueType::Int128),
		(ValueType::Int64, ValueType::Uint2, ValueType::Int128),
		(ValueType::Int64, ValueType::Uint4, ValueType::Int128),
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
		(ValueType::Int128, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Int128, ValueType::Float4, ValueType::Float64),
		(ValueType::Int128, ValueType::Float64, ValueType::Float64),
		(ValueType::Int128, ValueType::Int1, ValueType::Int128),
		(ValueType::Int128, ValueType::Int2, ValueType::Int128),
		(ValueType::Int128, ValueType::Int4, ValueType::Int128),
		(ValueType::Int128, ValueType::Int64, ValueType::Int128),
		(ValueType::Int128, ValueType::Int128, ValueType::Int128),
		(ValueType::Int128, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Int128, ValueType::Uint1, ValueType::Int128),
		(ValueType::Int128, ValueType::Uint2, ValueType::Int128),
		(ValueType::Int128, ValueType::Uint4, ValueType::Int128),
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
		ValueType::Boolean,
		ValueType::Float4,
		ValueType::Float64,
		ValueType::Int1,
		ValueType::Int2,
		ValueType::Int4,
		ValueType::Int64,
		ValueType::Int128,
		ValueType::Utf8,
		ValueType::Uint1,
		ValueType::Uint2,
		ValueType::Uint4,
		ValueType::Uint64,
		ValueType::Uint128,
	];
	for ty in kinds {
		assert_eq!(ValueType::promote(ValueType::Utf8, ty), ValueType::Utf8);
	}
}

#[test]
fn test_promote_uint1() {
	let cases = [
		(ValueType::Uint1, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Uint1, ValueType::Float4, ValueType::Float64),
		(ValueType::Uint1, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint1, ValueType::Int1, ValueType::Int2),
		(ValueType::Uint1, ValueType::Int2, ValueType::Int4),
		(ValueType::Uint1, ValueType::Int4, ValueType::Int64),
		(ValueType::Uint1, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint1, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint1, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint1, ValueType::Uint1, ValueType::Uint2),
		(ValueType::Uint1, ValueType::Uint2, ValueType::Uint4),
		(ValueType::Uint1, ValueType::Uint4, ValueType::Uint64),
		(ValueType::Uint1, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint1, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_uint2() {
	let cases = [
		(ValueType::Uint2, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Uint2, ValueType::Float4, ValueType::Float64),
		(ValueType::Uint2, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint2, ValueType::Int1, ValueType::Int4),
		(ValueType::Uint2, ValueType::Int2, ValueType::Int4),
		(ValueType::Uint2, ValueType::Int4, ValueType::Int64),
		(ValueType::Uint2, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint2, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint2, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint2, ValueType::Uint1, ValueType::Uint4),
		(ValueType::Uint2, ValueType::Uint2, ValueType::Uint4),
		(ValueType::Uint2, ValueType::Uint4, ValueType::Uint64),
		(ValueType::Uint2, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint2, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_uint4() {
	let cases = [
		(ValueType::Uint4, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Uint4, ValueType::Float4, ValueType::Float64),
		(ValueType::Uint4, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint4, ValueType::Int1, ValueType::Int64),
		(ValueType::Uint4, ValueType::Int2, ValueType::Int64),
		(ValueType::Uint4, ValueType::Int4, ValueType::Int64),
		(ValueType::Uint4, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint4, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint4, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint4, ValueType::Uint1, ValueType::Uint64),
		(ValueType::Uint4, ValueType::Uint2, ValueType::Uint64),
		(ValueType::Uint4, ValueType::Uint4, ValueType::Uint64),
		(ValueType::Uint4, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint4, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn test_promote_uint64() {
	let cases = [
		(ValueType::Uint64, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Uint64, ValueType::Float4, ValueType::Float64),
		(ValueType::Uint64, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint64, ValueType::Int1, ValueType::Int128),
		(ValueType::Uint64, ValueType::Int2, ValueType::Int128),
		(ValueType::Uint64, ValueType::Int4, ValueType::Int128),
		(ValueType::Uint64, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint64, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint64, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint64, ValueType::Uint1, ValueType::Uint128),
		(ValueType::Uint64, ValueType::Uint2, ValueType::Uint128),
		(ValueType::Uint64, ValueType::Uint4, ValueType::Uint128),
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
		ValueType::Boolean,
		ValueType::Float4,
		ValueType::Float64,
		ValueType::Int1,
		ValueType::Int2,
		ValueType::Int4,
		ValueType::Int64,
		ValueType::Int128,
		ValueType::Uint1,
		ValueType::Uint2,
		ValueType::Uint4,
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
		ValueType::DictionaryId,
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
	assert_eq!(ValueType::promote(ValueType::Any, ValueType::Option(Box::new(ValueType::Int4))), ValueType::Any);
	assert_eq!(ValueType::promote(ValueType::Option(Box::new(ValueType::Int4)), ValueType::Any), ValueType::Any);
}

#[test]
fn test_promote_uint128() {
	let cases = [
		(ValueType::Uint128, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Uint128, ValueType::Float4, ValueType::Float64),
		(ValueType::Uint128, ValueType::Float64, ValueType::Float64),
		(ValueType::Uint128, ValueType::Int1, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int2, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int4, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int128, ValueType::Int128),
		(ValueType::Uint128, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Uint128, ValueType::Uint1, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint2, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint4, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint128, ValueType::Uint128),
	];
	for (left, right, expected) in cases {
		assert_eq!(ValueType::promote(left, right), expected);
	}
}

#[test]
fn promote_to_decimal_keeps_the_widest_scale_at_full_precision() {
	let narrow = ValueType::decimal(Precision::new(10), Scale::new(2));
	let deep = ValueType::decimal(Precision::new(20), Scale::new(5));
	assert_eq!(ValueType::promote(narrow.clone(), deep), ValueType::decimal(Precision::MAX, Scale::new(5)));
	assert_eq!(
		ValueType::promote(narrow.clone(), ValueType::Int4),
		ValueType::decimal(Precision::MAX, Scale::new(2))
	);
	assert_eq!(ValueType::promote(ValueType::Float64, narrow), ValueType::decimal(Precision::MAX, Scale::new(2)));
}
