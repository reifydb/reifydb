// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter;

use crate::value::value_type::ValueType;

fn opt(inner: ValueType) -> ValueType {
	ValueType::Option(Box::new(inner))
}

#[test]
fn empty_input_returns_any() {
	assert_eq!(ValueType::super_type_of(Vec::<ValueType>::new()), ValueType::Any);
}

#[test]
fn single_element_passes_through_for_all_representative_types() {
	let cases = [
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
		opt(ValueType::Int4),
	];
	for ty in cases {
		let input = [ty.clone()];
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, ty, "single-element identity failed for {:?}", ty);
	}
}

#[test]
fn pair_grid() {
	let cases: &[(ValueType, ValueType, ValueType)] = &[
		(ValueType::Int1, ValueType::Int1, ValueType::Int2),
		(ValueType::Int2, ValueType::Int2, ValueType::Int4),
		(ValueType::Int4, ValueType::Int4, ValueType::Int64),
		(ValueType::Int64, ValueType::Int64, ValueType::Int128),
		(ValueType::Int128, ValueType::Int128, ValueType::Int128),
		(ValueType::Int1, ValueType::Int2, ValueType::Int4),
		(ValueType::Int1, ValueType::Int4, ValueType::Int64),
		(ValueType::Int1, ValueType::Int64, ValueType::Int128),
		(ValueType::Int1, ValueType::Int128, ValueType::Int128),
		(ValueType::Int2, ValueType::Int4, ValueType::Int64),
		(ValueType::Int2, ValueType::Int64, ValueType::Int128),
		(ValueType::Int4, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint1, ValueType::Uint1, ValueType::Uint2),
		(ValueType::Uint2, ValueType::Uint2, ValueType::Uint4),
		(ValueType::Uint4, ValueType::Uint4, ValueType::Uint64),
		(ValueType::Uint64, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint128, ValueType::Uint128),
		(ValueType::Uint1, ValueType::Uint4, ValueType::Uint64),
		(ValueType::Uint4, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint1, ValueType::Int1, ValueType::Int2),
		(ValueType::Int1, ValueType::Uint1, ValueType::Int2),
		(ValueType::Uint4, ValueType::Int4, ValueType::Int64),
		(ValueType::Int4, ValueType::Uint4, ValueType::Int64),
		(ValueType::Uint4, ValueType::Int64, ValueType::Int128),
		(ValueType::Int4, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int64, ValueType::Uint4, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int1, ValueType::Int128),
		(ValueType::Int1, ValueType::Uint128, ValueType::Int128),
		(ValueType::Float4, ValueType::Float4, ValueType::Float64),
		(ValueType::Float4, ValueType::Float64, ValueType::Float64),
		(ValueType::Float64, ValueType::Float4, ValueType::Float64),
		(ValueType::Float64, ValueType::Float64, ValueType::Float64),
		(ValueType::Float4, ValueType::Int1, ValueType::Float64),
		(ValueType::Float4, ValueType::Int64, ValueType::Float64),
		(ValueType::Float4, ValueType::Uint4, ValueType::Float64),
		(ValueType::Float64, ValueType::Int128, ValueType::Float64),
		(ValueType::Boolean, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Int4, ValueType::Boolean),
		(ValueType::Int4, ValueType::Boolean, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Float4, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Float64, ValueType::Boolean),
		(ValueType::Boolean, ValueType::Uint64, ValueType::Boolean),
		(ValueType::Utf8, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Utf8, ValueType::Boolean, ValueType::Utf8),
		(ValueType::Boolean, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Utf8, ValueType::Int4, ValueType::Utf8),
		(ValueType::Int4, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Utf8, ValueType::Float64, ValueType::Utf8),
		(ValueType::Utf8, ValueType::Uint128, ValueType::Utf8),
	];
	for (l, r, expected) in cases {
		let got = ValueType::super_type_of([l.clone(), r.clone()]);
		assert_eq!(got, *expected, "pair [{:?}, {:?}] expected {:?} got {:?}", l, r, expected, got);
	}
}

#[test]
fn triple_fold() {
	let cases: &[(ValueType, ValueType, ValueType, ValueType)] = &[
		(ValueType::Int1, ValueType::Int1, ValueType::Int1, ValueType::Int4),
		(ValueType::Int1, ValueType::Int2, ValueType::Int4, ValueType::Int64),
		(ValueType::Int1, ValueType::Int4, ValueType::Int64, ValueType::Int128),
		(ValueType::Int1, ValueType::Utf8, ValueType::Int4, ValueType::Utf8),
		(ValueType::Int4, ValueType::Boolean, ValueType::Float64, ValueType::Boolean),
		(ValueType::Int2, ValueType::Int2, ValueType::Int2, ValueType::Int64),
		(ValueType::Uint1, ValueType::Uint1, ValueType::Uint1, ValueType::Uint4),
		(ValueType::Float4, ValueType::Int4, ValueType::Int2, ValueType::Float64),
	];
	for (a, b, c, expected) in cases {
		let got = ValueType::super_type_of([a.clone(), b.clone(), c.clone()]);
		assert_eq!(got, *expected, "triple [{:?}, {:?}, {:?}] expected {:?} got {:?}", a, b, c, expected, got);
	}
}

#[test]
fn accepts_vec_input() {
	let input: Vec<ValueType> = vec![ValueType::Int1, ValueType::Int1];
	assert_eq!(ValueType::super_type_of(input), ValueType::Int2);
}

#[test]
fn accepts_slice_iter_cloned_input() {
	let input: &[ValueType] = &[ValueType::Int1, ValueType::Int1];
	assert_eq!(ValueType::super_type_of(input.iter().cloned()), ValueType::Int2);
}

#[test]
fn signed_progressive_widening() {
	let cases: &[(Vec<ValueType>, ValueType)] = &[
		(vec![ValueType::Int1, ValueType::Int1, ValueType::Int1], ValueType::Int4),
		(vec![ValueType::Int1, ValueType::Int1, ValueType::Int1, ValueType::Int1], ValueType::Int64),
		(
			vec![ValueType::Int1, ValueType::Int1, ValueType::Int1, ValueType::Int1, ValueType::Int1],
			ValueType::Int128,
		),
		(
			vec![
				ValueType::Int1,
				ValueType::Int1,
				ValueType::Int1,
				ValueType::Int1,
				ValueType::Int1,
				ValueType::Int1,
			],
			ValueType::Int128,
		),
	];
	for (input, expected) in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, *expected, "input {:?} expected {:?} got {:?}", input, expected, got);
	}
}

#[test]
fn unsigned_progressive_widening() {
	let cases: &[(Vec<ValueType>, ValueType)] = &[
		(vec![ValueType::Uint1, ValueType::Uint1, ValueType::Uint1], ValueType::Uint4),
		(vec![ValueType::Uint1, ValueType::Uint1, ValueType::Uint1, ValueType::Uint1], ValueType::Uint64),
		(
			vec![ValueType::Uint1, ValueType::Uint1, ValueType::Uint1, ValueType::Uint1, ValueType::Uint1],
			ValueType::Uint128,
		),
		(
			vec![
				ValueType::Uint1,
				ValueType::Uint1,
				ValueType::Uint1,
				ValueType::Uint1,
				ValueType::Uint1,
				ValueType::Uint1,
			],
			ValueType::Uint128,
		),
	];
	for (input, expected) in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, *expected, "input {:?} expected {:?} got {:?}", input, expected, got);
	}
}

#[test]
fn widening_saturates_at_int128() {
	let cases: &[(Vec<ValueType>, ValueType)] = &[
		(vec![ValueType::Int128, ValueType::Int1, ValueType::Int4, ValueType::Int64], ValueType::Int128),
		(vec![ValueType::Int128, ValueType::Int128, ValueType::Int128], ValueType::Int128),
		(vec![ValueType::Int64, ValueType::Int64, ValueType::Int64, ValueType::Int64], ValueType::Int128),
	];
	for (input, expected) in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, *expected, "input {:?} expected {:?} got {:?}", input, expected, got);
	}
}

#[test]
fn widening_saturates_at_uint128() {
	let cases: &[(Vec<ValueType>, ValueType)] = &[
		(vec![ValueType::Uint128, ValueType::Uint1, ValueType::Uint4, ValueType::Uint64], ValueType::Uint128),
		(vec![ValueType::Uint128, ValueType::Uint128, ValueType::Uint128], ValueType::Uint128),
		(vec![ValueType::Uint64, ValueType::Uint64, ValueType::Uint64, ValueType::Uint64], ValueType::Uint128),
	];
	for (input, expected) in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, *expected, "input {:?} expected {:?} got {:?}", input, expected, got);
	}
}

#[test]
fn float_presence_dominates() {
	let cases: &[(Vec<ValueType>, ValueType)] = &[
		(vec![ValueType::Int1, ValueType::Int2, ValueType::Float4], ValueType::Float64),
		(vec![ValueType::Float4, ValueType::Int1, ValueType::Int2], ValueType::Float64),
		(vec![ValueType::Int1, ValueType::Float64, ValueType::Uint4], ValueType::Float64),
	];
	for (input, expected) in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, *expected, "input {:?} expected {:?} got {:?}", input, expected, got);
	}
}

#[test]
fn utf8_presence_dominates() {
	let cases: &[Vec<ValueType>] = &[
		vec![ValueType::Int1, ValueType::Int2, ValueType::Utf8],
		vec![ValueType::Utf8, ValueType::Int1, ValueType::Int2],
		vec![ValueType::Utf8, ValueType::Utf8, ValueType::Utf8],
		vec![ValueType::Uint128, ValueType::Utf8, ValueType::Int4],
	];
	for input in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, ValueType::Utf8, "input {:?} expected Utf8 got {:?}", input, got);
	}
}

#[test]
fn boolean_presence_dominates_over_numeric() {
	let cases: &[Vec<ValueType>] = &[
		vec![ValueType::Boolean, ValueType::Int1, ValueType::Int2],
		vec![ValueType::Int1, ValueType::Boolean, ValueType::Int4],
		vec![ValueType::Boolean, ValueType::Boolean, ValueType::Boolean],
	];
	for input in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, ValueType::Boolean, "input {:?} expected Boolean got {:?}", input, got);
	}
}

#[test]
fn utf8_dominates_boolean() {
	assert_eq!(ValueType::super_type_of([ValueType::Boolean, ValueType::Utf8, ValueType::Int4]), ValueType::Utf8);
	assert_eq!(ValueType::super_type_of([ValueType::Int4, ValueType::Boolean, ValueType::Utf8]), ValueType::Utf8);
	assert_eq!(
		ValueType::super_type_of([ValueType::Utf8, ValueType::Boolean, ValueType::Boolean]),
		ValueType::Utf8
	);
}

#[test]
fn option_on_left_short_circuits() {
	assert_eq!(ValueType::super_type_of([opt(ValueType::Int4), ValueType::Int1]), opt(ValueType::Int4));
	assert_eq!(ValueType::super_type_of([opt(ValueType::Int4), ValueType::Int128]), opt(ValueType::Int4));
	assert_eq!(ValueType::super_type_of([opt(ValueType::Utf8), ValueType::Boolean]), opt(ValueType::Utf8));
	assert_eq!(ValueType::super_type_of([opt(opt(ValueType::Int4)), ValueType::Int1]), opt(opt(ValueType::Int4)));
	assert_eq!(
		ValueType::super_type_of([opt(ValueType::Int4), ValueType::Int1, ValueType::Int2]),
		opt(ValueType::Int4)
	);
}

#[test]
fn option_on_right_short_circuits_to_left() {
	assert_eq!(ValueType::super_type_of([ValueType::Int1, opt(ValueType::Int4)]), ValueType::Int1);
	assert_eq!(ValueType::super_type_of([ValueType::Int128, opt(ValueType::Int4)]), ValueType::Int128);
	assert_eq!(ValueType::super_type_of([ValueType::Boolean, opt(ValueType::Utf8)]), ValueType::Boolean);
	assert_eq!(ValueType::super_type_of([ValueType::Utf8, opt(ValueType::Int4)]), ValueType::Utf8);
}

#[test]
fn non_numeric_pass_through() {
	let cases = [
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
	];
	for ty in cases {
		let got = ValueType::super_type_of([ty.clone(), ty.clone()]);
		assert_eq!(got, ty, "pass-through failed for {:?}", ty);
		let got3 = ValueType::super_type_of([ty.clone(), ty.clone(), ty.clone()]);
		assert_eq!(got3, ty, "pass-through triple failed for {:?}", ty);
	}
}

#[test]
fn mixed_integer_widths_regression() {
	let input = [ValueType::Int128, ValueType::Int128, ValueType::Int128, ValueType::Int64, ValueType::Int1];
	assert_eq!(ValueType::super_type_of(input), ValueType::Int128);
}

#[test]
fn any_is_absorbing() {
	let others = [
		ValueType::Int4,
		ValueType::Uint64,
		ValueType::Utf8,
		ValueType::Boolean,
		ValueType::Float4,
		ValueType::Float64,
		ValueType::Date,
		ValueType::Uuid4,
		ValueType::Blob,
		opt(ValueType::Int4),
	];
	for ty in &others {
		assert_eq!(ValueType::super_type_of([ValueType::Any, ty.clone()]), ValueType::Any, "[Any, {:?}]", ty);
		assert_eq!(ValueType::super_type_of([ty.clone(), ValueType::Any]), ValueType::Any, "[{:?}, Any]", ty);
	}
	assert_eq!(ValueType::super_type_of([ValueType::Int4, ValueType::Any, ValueType::Int2]), ValueType::Any);
	assert_eq!(ValueType::super_type_of([ValueType::Int1, ValueType::Int2, ValueType::Any]), ValueType::Any);
	assert_eq!(ValueType::super_type_of([ValueType::Any, ValueType::Any, ValueType::Int4]), ValueType::Any);
}

#[test]
fn large_input_stable() {
	let input: Vec<ValueType> = iter::repeat_n(ValueType::Int1, 1000).collect();
	assert_eq!(ValueType::super_type_of(input), ValueType::Int128);
}
