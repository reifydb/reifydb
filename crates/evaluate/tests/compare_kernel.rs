// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc};

use arrow_array::{Array, ArrayRef, BooleanArray, Float32Array, Float64Array};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_ord::cmp;
use arrow_schema::FieldRef;
use reifydb_core::value::column::{factory, nulls::with_nulls};
use reifydb_evaluate::expression::compare::{
	CompareOp, Equal, GreaterThan, GreaterThanEqual, LessThan, LessThanEqual, NotEqual, compare_columns,
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	value::{
		column_view::{ColumnView, ViewData},
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		uuid::parse::parse_uuid7,
		value_type::{
			ValueType,
			field::{FieldType, named},
		},
	},
};

const NEGATIVE_NAN: f64 = f64::from_bits(0xfff8_0000_0000_0000);
const NEGATIVE_NAN_F32: f32 = f32::from_bits(0xffc0_0000);

fn compare<Op: CompareOp>(left: (FieldRef, ArrayRef), right: (FieldRef, ArrayRef)) -> (FieldRef, ArrayRef) {
	// A pair that should compare must panic here, never come back as an ordinary type error.
	compare_columns::<Op>(
		&factory::rename(left, "left"),
		&factory::rename(right, "right"),
		Fragment::testing_empty(),
		|_, l: ValueType, r: ValueType| -> Diagnostic { panic!("no comparison between {l:?} and {r:?}") },
	)
	.unwrap()
}

fn try_compare<Op: CompareOp>(
	left: (FieldRef, ArrayRef),
	right: (FieldRef, ArrayRef),
) -> Result<(FieldRef, ArrayRef), ValueError> {
	compare_columns::<Op>(
		&factory::rename(left, "left"),
		&factory::rename(right, "right"),
		Fragment::testing_empty(),
		|_, l: ValueType, r: ValueType| -> Diagnostic {
			Diagnostic {
				code: "TEST".to_string(),
				message: format!("no comparison between {l:?} and {r:?}"),
				..Default::default()
			}
		},
	)
}

fn bools(column: (FieldRef, ArrayRef)) -> Vec<Option<bool>> {
	let view = ColumnView::try_from(&column).unwrap();
	let ViewData::Bool(a) = &view.data else {
		panic!("comparison must return a bool column, got {:?}", view.get_type())
	};
	(0..a.len())
		.map(|i| {
			if a.is_null(i) {
				None
			} else {
				Some(a.value(i))
			}
		})
		.collect()
}

#[test]
fn nan_equals_nan() {
	// IEEE says NaN != NaN, so without the NaN rule a NaN value would never equal itself.
	let result = compare::<Equal>(factory::float64("", [f64::NAN]), factory::float64("", [f64::NAN]));
	assert_eq!(bools(result), vec![Some(true)]);
}

#[test]
fn nan_above_every_number() {
	// IEEE leaves NaN unordered, so without the NaN rule sort and filter would disagree on it.
	let result = compare::<GreaterThan>(factory::float64("", [f64::NAN]), factory::float64("", [1.0]));
	assert_eq!(bools(result), vec![Some(true)]);
}

#[test]
fn negative_zero_equals_zero() {
	// A bitwise or total-order compare splits -0.0 from 0.0; the compare must never do that.
	let result = compare::<Equal>(factory::float64("", [-0.0]), factory::float64("", [0.0]));
	assert_eq!(bools(result), vec![Some(true)]);
}

#[test]
fn float32_nan_equals_float64_nan() {
	// The float32 to float64 cast must keep a NaN a NaN, otherwise mixed-width NaNs differ.
	let result = compare::<Equal>(factory::float32("", [f32::NAN]), factory::float64("", [f64::NAN]));
	assert_eq!(bools(result), vec![Some(true)]);
}

#[test]
fn false_below_true() {
	// Ordering on bool must be allowed and must put false before true.
	let result = compare::<LessThan>(factory::bool("", [false, true]), factory::bool("", [true, true]));
	assert_eq!(bools(result), vec![Some(true), Some(false)]);
}

#[test]
fn int32_column_vs_one_row_int8() {
	// A one-row right side must broadcast to every row after widening int8 to int32.
	let result = compare::<Equal>(factory::int32("", [4, 5, 6]), factory::int8("", [5]));
	assert_eq!(bools(result), vec![Some(false), Some(true), Some(false)]);
}

#[test]
fn one_row_left_side() {
	// A one-row left side must broadcast too, and keep the operand order for a non-symmetric op.
	let result = compare::<LessThan>(factory::int8("", [5]), factory::int32("", [4, 5, 6]));
	assert_eq!(bools(result), vec![Some(false), Some(false), Some(true)]);
}

#[test]
fn signed_vs_unsigned_never_wraps() {
	// Casting -1 into u64 or u64::MAX into i64 would flip this; the common type must hold both.
	let result = compare::<LessThan>(factory::int64("", [-1]), factory::uint64("", [u64::MAX]));
	assert_eq!(bools(result), vec![Some(true)]);
}

#[test]
fn i128_vs_u128_extremes() {
	// Neither i128 nor u128 holds both sides; only the 256-bit storage target orders them right.
	let result = compare::<LessThan>(
		factory::int128("", [i128::MIN, i128::MAX]),
		factory::uint128("", [u128::MAX, u128::MAX]),
	);
	assert_eq!(bools(result), vec![Some(true), Some(true)]);
}

#[test]
fn uuid7_order() {
	// Byte order of uuid7 must follow creation time, otherwise time-ordered ids compare wrong.
	let earlier = parse_uuid7(Fragment::internal("01890a5d-ac96-774b-bcce-b302099a8057")).unwrap();
	let later = parse_uuid7(Fragment::internal("01890a5d-ac97-774b-bcce-b302099a8057")).unwrap();
	let result = compare::<LessThan>(factory::uuid7("", [earlier]), factory::uuid7("", [later]));
	assert_eq!(bools(result), vec![Some(true)]);
}

#[test]
fn duration_months_before_days() {
	// Months must outrank days in the field order, so 1 month is above 31 days.
	let result = compare::<GreaterThan>(
		factory::duration("", [Duration::from_months(1).unwrap()]),
		factory::duration("", [Duration::from_days(31).unwrap()]),
	);
	assert_eq!(bools(result), vec![Some(true)]);
}

#[test]
fn none_on_either_side() {
	// A none row must give none, never a stale value from the storage behind it.
	let result =
		compare::<Equal>(masked(factory::int32("", [1, 2]), vec![true, false]), factory::int32("", [1, 2]));
	assert_eq!(bools(result), vec![Some(true), None]);
}

#[test]
fn untyped_none() {
	// An untyped none against a typed column must give none, never a type error.
	let result = compare::<Equal>(factory::none_typed("", ValueType::Any, 2), factory::int32("", [1, 2]));
	assert_eq!(bools(result), vec![None, None]);
}

#[test]
fn decimal_vs_int32() {
	// Decimal must still compare against ints through the kernel, not fail as a type error.
	let result = compare::<GreaterThan>(
		factory::decimal("", Precision::new(2), Scale::new(1), [Decimal::from_str("1.5").unwrap()]),
		factory::int32("", [1]),
	);
	assert_eq!(bools(result), vec![Some(true)]);
}

#[test]
fn date_vs_datetime() {
	// Date and datetime share no common type, so the comparison must be a type error.
	let result = try_compare::<LessThan>(
		factory::date("", vec![Date::new(2024, 1, 1).unwrap()]),
		factory::datetime("", vec![DateTime::from_nanos(0)]),
	);
	assert!(result.is_err(), "date vs datetime must be a type error, got {result:?}");
}

#[test]
fn length_mismatch() {
	// Two multi-row columns of different length must fail, never silently truncate.
	let result = try_compare::<Equal>(factory::int32("", [1, 2]), factory::int32("", [1, 2, 3]));
	assert!(result.is_err(), "length mismatch must be an error, got {result:?}");
}

fn floats<Op: CompareOp>(left: &[f64], right: &[f64]) -> Vec<Option<bool>> {
	bools(compare::<Op>(factory::float64("", left.to_vec()), factory::float64("", right.to_vec())))
}

#[test]
fn every_operator_places_nan_above_every_number() {
	// Each operator has its own float rule, so one wrong rule would split sort and filter on NaN.
	let left = [f64::NAN, f64::NAN, 1.0, f64::INFINITY];
	let right = [f64::NAN, 1.0, f64::NAN, f64::NAN];
	assert_eq!(floats::<Equal>(&left, &right), vec![Some(true), Some(false), Some(false), Some(false)]);
	assert_eq!(floats::<NotEqual>(&left, &right), vec![Some(false), Some(true), Some(true), Some(true)]);
	assert_eq!(floats::<LessThan>(&left, &right), vec![Some(false), Some(false), Some(true), Some(true)]);
	assert_eq!(floats::<LessThanEqual>(&left, &right), vec![Some(true), Some(false), Some(true), Some(true)]);
	assert_eq!(floats::<GreaterThan>(&left, &right), vec![Some(false), Some(true), Some(false), Some(false)]);
	assert_eq!(floats::<GreaterThanEqual>(&left, &right), vec![Some(true), Some(true), Some(false), Some(false)]);
}

#[test]
fn a_nan_with_the_sign_bit_set_is_still_the_largest_value() {
	// x86 produces 0.0 / 0.0 with the sign bit set; a bitwise total order would sort it below -Infinity.
	let left = [NEGATIVE_NAN, NEGATIVE_NAN, NEGATIVE_NAN];
	let right = [f64::NAN, f64::NEG_INFINITY, f64::MAX];
	assert_eq!(floats::<Equal>(&left, &right), vec![Some(true), Some(false), Some(false)]);
	assert_eq!(floats::<GreaterThan>(&left, &right), vec![Some(false), Some(true), Some(true)]);
	assert_eq!(floats::<LessThan>(&left, &right), vec![Some(false), Some(false), Some(false)]);
}

#[test]
fn negative_zero_is_neither_below_nor_above_zero() {
	// A total order ranks -0.0 below 0.0, so a filter on `< 0` would keep a zero row.
	let left = [-0.0, 0.0];
	let right = [0.0, -0.0];
	assert_eq!(floats::<LessThan>(&left, &right), vec![Some(false), Some(false)]);
	assert_eq!(floats::<GreaterThan>(&left, &right), vec![Some(false), Some(false)]);
	assert_eq!(floats::<LessThanEqual>(&left, &right), vec![Some(true), Some(true)]);
	assert_eq!(floats::<NotEqual>(&left, &right), vec![Some(false), Some(false)]);
}

#[test]
fn a_one_row_float_side_is_compared_against_every_row() {
	// A one-row side is broadcast, so it must be read once per row on either side, never only at row 0.
	let column = || factory::float64("", [1.0, f64::NAN, 3.0]);
	let one = || factory::float64("", [f64::NAN]);
	assert_eq!(bools(compare::<Equal>(column(), one())), vec![Some(false), Some(true), Some(false)]);
	assert_eq!(bools(compare::<LessThan>(one(), column())), vec![Some(false), Some(false), Some(false)]);
	assert_eq!(bools(compare::<LessThan>(column(), one())), vec![Some(true), Some(false), Some(true)]);
}

#[test]
fn a_none_float_row_gives_none_on_either_side_and_with_a_one_row_side() {
	// The float loop builds its own result, so it must carry the none mask the Arrow kernel used to.
	let with_none = || factory::float64_with_bitvec("", [1.0, f64::NAN], vec![true, false]);
	let result = compare::<Equal>(with_none(), factory::float64("", [1.0, f64::NAN]));
	assert_eq!(bools(result), vec![Some(true), None]);
	let result = compare::<Equal>(factory::float64("", [1.0, f64::NAN]), with_none());
	assert_eq!(bools(result), vec![Some(true), None]);
	let result = compare::<Equal>(with_none(), factory::float64("", [1.0]));
	assert_eq!(bools(result), vec![Some(true), None]);
	let result = compare::<Equal>(factory::float64("", [1.0]), with_none());
	assert_eq!(bools(result), vec![Some(true), None]);
}

#[test]
fn float32_columns_follow_the_same_rules_without_a_cast() {
	// Two float32 columns skip the float64 cast, so the float32 path needs its own pin.
	let left = factory::float32("", [-0.0, f32::NAN, 1.0]);
	let right = factory::float32("", [0.0, f32::NAN, f32::NAN]);
	assert_eq!(bools(compare::<Equal>(left.clone(), right.clone())), vec![Some(true), Some(true), Some(false)]);
	assert_eq!(bools(compare::<LessThan>(left, right)), vec![Some(false), Some(false), Some(true)]);
}

#[test]
fn an_int_against_a_float_uses_the_float_rules() {
	// A mixed pair is cast to float64 first, so NaN must still rank above the int.
	let result = compare::<LessThan>(factory::int32("", [1, 2]), factory::float64("", [f64::NAN, 1.5]));
	assert_eq!(bools(result), vec![Some(true), Some(false)]);
}

fn raw(ty: ValueType, array: ArrayRef) -> (FieldRef, ArrayRef) {
	named("", FieldType::from(ty), array)
}

fn kernel(result: BooleanArray) -> Vec<Option<bool>> {
	result.iter().collect()
}

fn assert_matches_kernel(ty: ValueType, left: ArrayRef, right: ArrayRef) {
	let l = || raw(ty.clone(), left.clone());
	let r = || raw(ty.clone(), right.clone());
	assert_eq!(bools(compare::<Equal>(l(), r())), kernel(cmp::eq(&left, &right).unwrap()));
	assert_eq!(bools(compare::<NotEqual>(l(), r())), kernel(cmp::neq(&left, &right).unwrap()));
	assert_eq!(bools(compare::<LessThan>(l(), r())), kernel(cmp::lt(&left, &right).unwrap()));
	assert_eq!(bools(compare::<LessThanEqual>(l(), r())), kernel(cmp::lt_eq(&left, &right).unwrap()));
	assert_eq!(bools(compare::<GreaterThan>(l(), r())), kernel(cmp::gt(&left, &right).unwrap()));
	assert_eq!(bools(compare::<GreaterThanEqual>(l(), r())), kernel(cmp::gt_eq(&left, &right).unwrap()));
}

#[test]
fn raw_float64_columns_compare_exactly_like_the_arrow_kernel() {
	// Floats must compare like the arrow kernel DataFusion calls, otherwise the engines split on -0.0 and NaN.
	let left: ArrayRef =
		Arc::new(Float64Array::from(vec![-0.0, 0.0, NEGATIVE_NAN, NEGATIVE_NAN, -0.0, NEGATIVE_NAN]));
	let right: ArrayRef =
		Arc::new(Float64Array::from(vec![0.0, -0.0, f64::NAN, f64::NEG_INFINITY, -0.0, NEGATIVE_NAN]));
	assert_matches_kernel(ValueType::Float64, left, right);
}

#[test]
fn raw_float32_columns_compare_exactly_like_the_arrow_kernel() {
	// Two float32 columns skip the float64 cast, so they must match the arrow kernel on their own path too.
	let left: ArrayRef = Arc::new(Float32Array::from(vec![
		-0.0,
		0.0,
		NEGATIVE_NAN_F32,
		NEGATIVE_NAN_F32,
		-0.0,
		NEGATIVE_NAN_F32,
	]));
	let right: ArrayRef =
		Arc::new(Float32Array::from(vec![0.0, -0.0, f32::NAN, f32::NEG_INFINITY, -0.0, NEGATIVE_NAN_F32]));
	assert_matches_kernel(ValueType::Float32, left, right);
}

#[test]
fn a_raw_float32_negative_nan_equals_a_float64_nan() {
	// The float32 to float64 widen must canonicalize, otherwise a raw negative NaN ranks below the float64 NaN.
	let float32 = raw(ValueType::Float32, Arc::new(Float32Array::from(vec![NEGATIVE_NAN_F32])));
	let result = compare::<Equal>(float32, factory::float64("", [f64::NAN]));
	assert_eq!(bools(result), vec![Some(true)]);
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
