// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter;

use crate::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	ordered_f64::OrderedF64,
	value_type::{ValueType, type_spec::TypeSpec},
};

#[test]
fn empty_input_returns_any() {
	assert_eq!(ValueType::super_type_of(Vec::<ValueType>::new()), ValueType::Any);
}

#[test]
fn single_element_passes_through_for_all_representative_types() {
	let cases = [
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
	for ty in cases {
		let input = [ty.clone()];
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, ty, "single-element identity failed for {:?}", ty);
	}
}

#[test]
fn pair_grid() {
	let cases: &[(ValueType, ValueType, ValueType)] = &[
		(ValueType::Int8, ValueType::Int8, ValueType::Int16),
		(ValueType::Int16, ValueType::Int16, ValueType::Int32),
		(ValueType::Int32, ValueType::Int32, ValueType::Int64),
		(ValueType::Int64, ValueType::Int64, ValueType::Int128),
		(ValueType::Int128, ValueType::Int128, ValueType::Int128),
		(ValueType::Int8, ValueType::Int16, ValueType::Int32),
		(ValueType::Int8, ValueType::Int32, ValueType::Int64),
		(ValueType::Int8, ValueType::Int64, ValueType::Int128),
		(ValueType::Int8, ValueType::Int128, ValueType::Int128),
		(ValueType::Int16, ValueType::Int32, ValueType::Int64),
		(ValueType::Int16, ValueType::Int64, ValueType::Int128),
		(ValueType::Int32, ValueType::Int64, ValueType::Int128),
		(ValueType::Uint8, ValueType::Uint8, ValueType::Uint16),
		(ValueType::Uint16, ValueType::Uint16, ValueType::Uint32),
		(ValueType::Uint32, ValueType::Uint32, ValueType::Uint64),
		(ValueType::Uint64, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint128, ValueType::Uint128, ValueType::Uint128),
		(ValueType::Uint8, ValueType::Uint32, ValueType::Uint64),
		(ValueType::Uint32, ValueType::Uint64, ValueType::Uint128),
		(ValueType::Uint8, ValueType::Int8, ValueType::Int16),
		(ValueType::Int8, ValueType::Uint8, ValueType::Int16),
		(ValueType::Uint32, ValueType::Int32, ValueType::Int64),
		(ValueType::Int32, ValueType::Uint32, ValueType::Int64),
		(ValueType::Uint32, ValueType::Int64, ValueType::Int128),
		(ValueType::Int32, ValueType::Uint64, ValueType::Int128),
		(ValueType::Int64, ValueType::Uint32, ValueType::Int128),
		(ValueType::Uint128, ValueType::Int8, ValueType::Int128),
		(ValueType::Int8, ValueType::Uint128, ValueType::Int128),
		(ValueType::Float32, ValueType::Float32, ValueType::Float64),
		(ValueType::Float32, ValueType::Float64, ValueType::Float64),
		(ValueType::Float64, ValueType::Float32, ValueType::Float64),
		(ValueType::Float64, ValueType::Float64, ValueType::Float64),
		(ValueType::Float32, ValueType::Int8, ValueType::Float64),
		(ValueType::Float32, ValueType::Int64, ValueType::Float64),
		(ValueType::Float32, ValueType::Uint32, ValueType::Float64),
		(ValueType::Float64, ValueType::Int128, ValueType::Float64),
		(ValueType::Bool, ValueType::Bool, ValueType::Bool),
		(ValueType::Bool, ValueType::Int32, ValueType::Bool),
		(ValueType::Int32, ValueType::Bool, ValueType::Bool),
		(ValueType::Bool, ValueType::Float32, ValueType::Bool),
		(ValueType::Bool, ValueType::Float64, ValueType::Bool),
		(ValueType::Bool, ValueType::Uint64, ValueType::Bool),
		(ValueType::Utf8, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Utf8, ValueType::Bool, ValueType::Utf8),
		(ValueType::Bool, ValueType::Utf8, ValueType::Utf8),
		(ValueType::Utf8, ValueType::Int32, ValueType::Utf8),
		(ValueType::Int32, ValueType::Utf8, ValueType::Utf8),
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
		(ValueType::Int8, ValueType::Int8, ValueType::Int8, ValueType::Int32),
		(ValueType::Int8, ValueType::Int16, ValueType::Int32, ValueType::Int64),
		(ValueType::Int8, ValueType::Int32, ValueType::Int64, ValueType::Int128),
		(ValueType::Int8, ValueType::Utf8, ValueType::Int32, ValueType::Utf8),
		(ValueType::Int32, ValueType::Bool, ValueType::Float64, ValueType::Bool),
		(ValueType::Int16, ValueType::Int16, ValueType::Int16, ValueType::Int64),
		(ValueType::Uint8, ValueType::Uint8, ValueType::Uint8, ValueType::Uint32),
		(ValueType::Float32, ValueType::Int32, ValueType::Int16, ValueType::Float64),
	];
	for (a, b, c, expected) in cases {
		let got = ValueType::super_type_of([a.clone(), b.clone(), c.clone()]);
		assert_eq!(got, *expected, "triple [{:?}, {:?}, {:?}] expected {:?} got {:?}", a, b, c, expected, got);
	}
}

#[test]
fn accepts_vec_input() {
	let input: Vec<ValueType> = vec![ValueType::Int8, ValueType::Int8];
	assert_eq!(ValueType::super_type_of(input), ValueType::Int16);
}

#[test]
fn accepts_slice_iter_cloned_input() {
	let input: &[ValueType] = &[ValueType::Int8, ValueType::Int8];
	assert_eq!(ValueType::super_type_of(input.iter().cloned()), ValueType::Int16);
}

#[test]
fn signed_progressive_widening() {
	let cases: &[(Vec<ValueType>, ValueType)] = &[
		(vec![ValueType::Int8, ValueType::Int8, ValueType::Int8], ValueType::Int32),
		(vec![ValueType::Int8, ValueType::Int8, ValueType::Int8, ValueType::Int8], ValueType::Int64),
		(
			vec![ValueType::Int8, ValueType::Int8, ValueType::Int8, ValueType::Int8, ValueType::Int8],
			ValueType::Int128,
		),
		(
			vec![
				ValueType::Int8,
				ValueType::Int8,
				ValueType::Int8,
				ValueType::Int8,
				ValueType::Int8,
				ValueType::Int8,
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
		(vec![ValueType::Uint8, ValueType::Uint8, ValueType::Uint8], ValueType::Uint32),
		(vec![ValueType::Uint8, ValueType::Uint8, ValueType::Uint8, ValueType::Uint8], ValueType::Uint64),
		(
			vec![ValueType::Uint8, ValueType::Uint8, ValueType::Uint8, ValueType::Uint8, ValueType::Uint8],
			ValueType::Uint128,
		),
		(
			vec![
				ValueType::Uint8,
				ValueType::Uint8,
				ValueType::Uint8,
				ValueType::Uint8,
				ValueType::Uint8,
				ValueType::Uint8,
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
		(vec![ValueType::Int128, ValueType::Int8, ValueType::Int32, ValueType::Int64], ValueType::Int128),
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
		(vec![ValueType::Uint128, ValueType::Uint8, ValueType::Uint32, ValueType::Uint64], ValueType::Uint128),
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
		(vec![ValueType::Int8, ValueType::Int16, ValueType::Float32], ValueType::Float64),
		(vec![ValueType::Float32, ValueType::Int8, ValueType::Int16], ValueType::Float64),
		(vec![ValueType::Int8, ValueType::Float64, ValueType::Uint32], ValueType::Float64),
	];
	for (input, expected) in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, *expected, "input {:?} expected {:?} got {:?}", input, expected, got);
	}
}

#[test]
fn utf8_presence_dominates() {
	let cases: &[Vec<ValueType>] = &[
		vec![ValueType::Int8, ValueType::Int16, ValueType::Utf8],
		vec![ValueType::Utf8, ValueType::Int8, ValueType::Int16],
		vec![ValueType::Utf8, ValueType::Utf8, ValueType::Utf8],
		vec![ValueType::Uint128, ValueType::Utf8, ValueType::Int32],
	];
	for input in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, ValueType::Utf8, "input {:?} expected Utf8 got {:?}", input, got);
	}
}

#[test]
fn boolean_presence_dominates_over_numeric() {
	let cases: &[Vec<ValueType>] = &[
		vec![ValueType::Bool, ValueType::Int8, ValueType::Int16],
		vec![ValueType::Int8, ValueType::Bool, ValueType::Int32],
		vec![ValueType::Bool, ValueType::Bool, ValueType::Bool],
	];
	for input in cases {
		let got = ValueType::super_type_of(input.iter().cloned());
		assert_eq!(got, ValueType::Bool, "input {:?} expected Bool got {:?}", input, got);
	}
}

#[test]
fn utf8_dominates_boolean() {
	assert_eq!(ValueType::super_type_of([ValueType::Bool, ValueType::Utf8, ValueType::Int32]), ValueType::Utf8);
	assert_eq!(ValueType::super_type_of([ValueType::Int32, ValueType::Bool, ValueType::Utf8]), ValueType::Utf8);
	assert_eq!(ValueType::super_type_of([ValueType::Utf8, ValueType::Bool, ValueType::Bool]), ValueType::Utf8);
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
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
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
	let input = [ValueType::Int128, ValueType::Int128, ValueType::Int128, ValueType::Int64, ValueType::Int8];
	assert_eq!(ValueType::super_type_of(input), ValueType::Int128);
}

#[test]
fn any_is_absorbing() {
	let others = [
		ValueType::Int32,
		ValueType::Uint64,
		ValueType::Utf8,
		ValueType::Bool,
		ValueType::Float32,
		ValueType::Float64,
		ValueType::Date,
		ValueType::Uuid4,
		ValueType::Blob,
	];
	for ty in &others {
		assert_eq!(ValueType::super_type_of([ValueType::Any, ty.clone()]), ValueType::Any, "[Any, {:?}]", ty);
		assert_eq!(ValueType::super_type_of([ty.clone(), ValueType::Any]), ValueType::Any, "[{:?}, Any]", ty);
	}
	assert_eq!(ValueType::super_type_of([ValueType::Int32, ValueType::Any, ValueType::Int16]), ValueType::Any);
	assert_eq!(ValueType::super_type_of([ValueType::Int8, ValueType::Int16, ValueType::Any]), ValueType::Any);
	assert_eq!(ValueType::super_type_of([ValueType::Any, ValueType::Any, ValueType::Int32]), ValueType::Any);
}

#[test]
fn large_input_stable() {
	let input: Vec<ValueType> = iter::repeat_n(ValueType::Int8, 1000).collect();
	assert_eq!(ValueType::super_type_of(input), ValueType::Int128);
}

#[test]
fn a_mixed_list_literal_takes_the_super_type_of_its_items() {
	// An element type taken from the first item would mistype every later item of a wider type.
	let mixed = Value::list_literal(vec![Value::Int8(1), Value::Float64(OrderedF64::try_from(2.5).unwrap())]);
	let super_type = ValueType::super_type_of([ValueType::Int8, ValueType::Float64]);
	assert_eq!(mixed.get_type(), ValueType::list_of(super_type));
	assert_eq!(ValueType::list_element_of([ValueType::Int32, ValueType::Int32]), ValueType::Int32);
	assert_eq!(ValueType::list_element_of([ValueType::Int32, ValueType::Utf8]), ValueType::Any);
	let narrow = ValueType::decimal(Precision::new(4), Scale::new(2));
	let wide = ValueType::decimal(Precision::new(5), Scale::new(1));
	assert_eq!(ValueType::list_element_of([narrow, wide]), ValueType::decimal(Precision::new(6), Scale::new(2)));
}
