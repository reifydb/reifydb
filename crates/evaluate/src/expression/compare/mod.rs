// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Display, sync::Arc};

use arrow_array::{
	Array, ArrayRef, ArrowPrimitiveType, BooleanArray, Datum, FixedSizeBinaryArray, PrimitiveArray, Scalar,
	types::{
		Decimal128Type, Decimal256Type, Float64Type, Int16Type, Int32Type, Int64Type, UInt16Type, UInt32Type,
		UInt64Type,
	},
};
use arrow_ord::cmp;
use arrow_schema::{Field, FieldRef};
use ethnum::I256;
use reifydb_core::{
	error::CoreError,
	internal_error,
	value::{
		arith::{family_digits, is_family},
		column::{
			arith::{length_mismatch, option::is_all_none},
			factory::none_typed,
			nulls::split_nulls,
		},
	},
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	return_error,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		constraint::{precision::Precision, scale::Scale},
		container::{
			decimal_array::{self, DecimalView, unscaled_from_arrow, unscaled_to_arrow},
			fixed_array,
			wide_int_array::{WideInt, wide_array, wides},
		},
		decimal::{
			Decimal,
			unscaled::{self, DECIMAL128_MAX_PRECISION},
		},
		into::IntoValue,
		ordered_f64::OrderedF64,
		value_type::{ValueType, field::from_field},
	},
};

use super::logic::bool_column;

pub trait CompareOp {
	const EQUALITY: bool = false;

	fn kernel(left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray, ValueError>;
}

pub struct Equal;
pub struct NotEqual;
pub struct GreaterThan;
pub struct GreaterThanEqual;
pub struct LessThan;
pub struct LessThanEqual;

impl CompareOp for Equal {
	const EQUALITY: bool = true;

	fn kernel(left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray, ValueError> {
		arrow_result(cmp::eq(left, right))
	}
}

impl CompareOp for NotEqual {
	const EQUALITY: bool = true;

	fn kernel(left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray, ValueError> {
		arrow_result(cmp::neq(left, right))
	}
}

impl CompareOp for GreaterThan {
	fn kernel(left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray, ValueError> {
		arrow_result(cmp::gt(left, right))
	}
}

impl CompareOp for GreaterThanEqual {
	fn kernel(left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray, ValueError> {
		arrow_result(cmp::gt_eq(left, right))
	}
}

impl CompareOp for LessThan {
	fn kernel(left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray, ValueError> {
		arrow_result(cmp::lt(left, right))
	}
}

impl CompareOp for LessThanEqual {
	fn kernel(left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray, ValueError> {
		arrow_result(cmp::lt_eq(left, right))
	}
}

fn arrow_result<E: Display>(result: Result<BooleanArray, E>) -> Result<BooleanArray, ValueError> {
	Ok(result.map_err(|err| CoreError::FrameError {
		message: err.to_string(),
	})?)
}

fn signed_rank(ty: &ValueType) -> Option<u8> {
	match ty {
		ValueType::Int8 => Some(1),
		ValueType::Int16 => Some(2),
		ValueType::Int32 => Some(3),
		ValueType::Int64 => Some(4),
		ValueType::Int128 => Some(5),
		_ => None,
	}
}

fn unsigned_rank(ty: &ValueType) -> Option<u8> {
	match ty {
		ValueType::Uint8 => Some(1),
		ValueType::Uint16 => Some(2),
		ValueType::Uint32 => Some(3),
		ValueType::Uint64 => Some(4),
		ValueType::Uint128 => Some(5),
		_ => None,
	}
}

fn signed_of_rank(rank: u8) -> ValueType {
	match rank {
		1 => ValueType::Int8,
		2 => ValueType::Int16,
		3 => ValueType::Int32,
		4 => ValueType::Int64,
		5 => ValueType::Int128,
		_ => ValueType::decimal(Precision::new(39), Scale::new(0)),
	}
}

fn unsigned_of_rank(rank: u8) -> ValueType {
	match rank {
		1 => ValueType::Uint8,
		2 => ValueType::Uint16,
		3 => ValueType::Uint32,
		4 => ValueType::Uint64,
		_ => ValueType::Uint128,
	}
}

pub(crate) fn compare_target(left: &ValueType, right: &ValueType) -> Option<ValueType> {
	if is_family(left) || is_family(right) {
		if left.is_floating_point() || right.is_floating_point() {
			return (left.is_number() && right.is_number()).then_some(ValueType::Float64);
		}
		let ((left_digits, left_scale), (right_digits, right_scale)) =
			(family_digits(left)?, family_digits(right)?);
		let scale = left_scale.max(right_scale);
		let precision = (left_digits.max(right_digits) + scale).min(Precision::MAX.value());
		return Some(ValueType::decimal(Precision::new(precision), Scale::new(scale)));
	}
	if left == right {
		return matches!(
			left,
			ValueType::Bool
				| ValueType::Float32 | ValueType::Float64
				| ValueType::Int8 | ValueType::Int16
				| ValueType::Int32 | ValueType::Int64
				| ValueType::Int128 | ValueType::Uint8
				| ValueType::Uint16 | ValueType::Uint32
				| ValueType::Uint64 | ValueType::Uint128
				| ValueType::Utf8 | ValueType::Blob
				| ValueType::Date | ValueType::DateTime
				| ValueType::Time | ValueType::Duration
				| ValueType::Uuid4 | ValueType::Uuid7
				| ValueType::IdentityId | ValueType::DictionaryId
		)
		.then(|| left.clone());
	}
	if left.is_floating_point() || right.is_floating_point() {
		return (left.is_number() && right.is_number()).then_some(ValueType::Float64);
	}
	match (signed_rank(left), unsigned_rank(left), signed_rank(right), unsigned_rank(right)) {
		(Some(l), _, Some(r), _) => Some(signed_of_rank(l.max(r))),
		(_, Some(l), _, Some(r)) => Some(unsigned_of_rank(l.max(r))),
		(Some(s), _, _, Some(u)) | (_, Some(u), Some(s), _) => Some(signed_of_rank(s.max(u + 1))),
		_ => None,
	}
}

pub(crate) fn field_compare_target(
	(left, left_type): (&Field, &ValueType),
	(right, right_type): (&Field, &ValueType),
	equality: bool,
) -> Result<Option<ValueType>, ValueError> {
	let target = compare_target(left_type, right_type);
	if target != Some(ValueType::DictionaryId) {
		return Ok(target);
	}
	let dictionary = from_field(left)?.dictionary_id;
	Ok((equality && dictionary.is_some() && dictionary == from_field(right)?.dictionary_id)
		.then_some(ValueType::DictionaryId))
}

fn wide_unary<W: WideInt, T: ArrowPrimitiveType>(
	array: &FixedSizeBinaryArray,
	f: impl Fn(W) -> T::Native,
) -> PrimitiveArray<T> {
	PrimitiveArray::new(wides::<W>(array).into_iter().map(f).collect(), array.logical_nulls())
}

fn to_wide<T: ArrowPrimitiveType, W: WideInt>(
	array: &PrimitiveArray<T>,
	f: impl Fn(T::Native) -> W,
) -> FixedSizeBinaryArray {
	fixed_array::attach_nulls(wide_array(array.values().iter().map(|&v| f(v))), array.logical_nulls())
}

macro_rules! widen {
	($array:expr, $to:ty, |$v:ident| $conv:expr) => {
		Arc::new($array.unary::<_, $to>(|$v| $conv)) as ArrayRef
	};
}

pub(crate) fn cast_to(column: &(FieldRef, ArrayRef), target: &ValueType) -> Result<ArrayRef, ValueError> {
	let view = ColumnView::try_from(column)?;
	if view.get_type().inner_type() == target {
		return Ok(column.1.clone());
	}
	Ok(match (target, &view.data) {
		(ValueType::Float64, ViewData::Float32(a)) => {
			widen!(a, Float64Type, |v| float32_to_f64(v))
		}
		(ValueType::Float64, ViewData::Int8(a)) => widen!(a, Float64Type, |v| v as f64),
		(ValueType::Float64, ViewData::Int16(a)) => widen!(a, Float64Type, |v| v as f64),
		(ValueType::Float64, ViewData::Int32(a)) => widen!(a, Float64Type, |v| v as f64),
		(ValueType::Float64, ViewData::Int64(a)) => widen!(a, Float64Type, |v| v as f64),
		(ValueType::Float64, ViewData::Int128(a)) => Arc::new(wide_unary::<i128, Float64Type>(a, |v| v as f64)),
		(ValueType::Float64, ViewData::Uint8(a)) => widen!(a, Float64Type, |v| v as f64),
		(ValueType::Float64, ViewData::Uint16(a)) => widen!(a, Float64Type, |v| v as f64),
		(ValueType::Float64, ViewData::Uint32(a)) => widen!(a, Float64Type, |v| v as f64),
		(ValueType::Float64, ViewData::Uint64(a)) => widen!(a, Float64Type, |v| v as f64),
		(ValueType::Float64, ViewData::Uint128(a)) => {
			Arc::new(wide_unary::<u128, Float64Type>(a, |v| v as f64))
		}
		(ValueType::Int16, ViewData::Int8(a)) => widen!(a, Int16Type, |v| v as i16),
		(ValueType::Int16, ViewData::Uint8(a)) => widen!(a, Int16Type, |v| v as i16),
		(ValueType::Int32, ViewData::Int8(a)) => widen!(a, Int32Type, |v| v as i32),
		(ValueType::Int32, ViewData::Int16(a)) => widen!(a, Int32Type, |v| v as i32),
		(ValueType::Int32, ViewData::Uint8(a)) => widen!(a, Int32Type, |v| v as i32),
		(ValueType::Int32, ViewData::Uint16(a)) => widen!(a, Int32Type, |v| v as i32),
		(ValueType::Int64, ViewData::Int8(a)) => widen!(a, Int64Type, |v| v as i64),
		(ValueType::Int64, ViewData::Int16(a)) => widen!(a, Int64Type, |v| v as i64),
		(ValueType::Int64, ViewData::Int32(a)) => widen!(a, Int64Type, |v| v as i64),
		(ValueType::Int64, ViewData::Uint8(a)) => widen!(a, Int64Type, |v| v as i64),
		(ValueType::Int64, ViewData::Uint16(a)) => widen!(a, Int64Type, |v| v as i64),
		(ValueType::Int64, ViewData::Uint32(a)) => widen!(a, Int64Type, |v| v as i64),
		(ValueType::Uint16, ViewData::Uint8(a)) => widen!(a, UInt16Type, |v| v as u16),
		(ValueType::Uint32, ViewData::Uint8(a)) => widen!(a, UInt32Type, |v| v as u32),
		(ValueType::Uint32, ViewData::Uint16(a)) => widen!(a, UInt32Type, |v| v as u32),
		(ValueType::Uint64, ViewData::Uint8(a)) => widen!(a, UInt64Type, |v| v as u64),
		(ValueType::Uint64, ViewData::Uint16(a)) => widen!(a, UInt64Type, |v| v as u64),
		(ValueType::Uint64, ViewData::Uint32(a)) => widen!(a, UInt64Type, |v| v as u64),
		(ValueType::Int128, ViewData::Int8(a)) => Arc::new(to_wide(a, |v| v as i128)),
		(ValueType::Int128, ViewData::Int16(a)) => Arc::new(to_wide(a, |v| v as i128)),
		(ValueType::Int128, ViewData::Int32(a)) => Arc::new(to_wide(a, |v| v as i128)),
		(ValueType::Int128, ViewData::Int64(a)) => Arc::new(to_wide(a, |v| v as i128)),
		(ValueType::Int128, ViewData::Uint8(a)) => Arc::new(to_wide(a, |v| v as i128)),
		(ValueType::Int128, ViewData::Uint16(a)) => Arc::new(to_wide(a, |v| v as i128)),
		(ValueType::Int128, ViewData::Uint32(a)) => Arc::new(to_wide(a, |v| v as i128)),
		(ValueType::Int128, ViewData::Uint64(a)) => Arc::new(to_wide(a, |v| v as i128)),
		(ValueType::Uint128, ViewData::Uint8(a)) => Arc::new(to_wide(a, |v| v as u128)),
		(ValueType::Uint128, ViewData::Uint16(a)) => Arc::new(to_wide(a, |v| v as u128)),
		(ValueType::Uint128, ViewData::Uint32(a)) => Arc::new(to_wide(a, |v| v as u128)),
		(ValueType::Uint128, ViewData::Uint64(a)) => Arc::new(to_wide(a, |v| v as u128)),
		(ValueType::Float64, ViewData::Decimal(a)) => family_to_float(a),
		(
			ValueType::Utf8,
			ViewData::Enum {
				container,
				..
			},
		) => Arc::new((*container).clone()),
		(
			ValueType::Decimal {
				precision,
				scale,
			},
			_,
		) => family_array(&column.1, &view, *precision, *scale),
		_ => unreachable!(),
	})
}

fn family_to_float(array: &DecimalView) -> ArrayRef {
	let divisor = 10f64.powi(i32::from(array.scale().value()));
	match array {
		DecimalView::Decimal128(a) => widen!(a, Float64Type, |v| unscaled_to_f64(I256::new(v), divisor)),
		DecimalView::Decimal256(a) => widen!(a, Float64Type, |v| unscaled_to_f64(unscaled_from_arrow(v), divisor)),
	}
}

pub(crate) fn widen_value(value: Value, target: &ValueType) -> Result<Value, ValueError> {
	if matches!(value, Value::None { .. }) {
		return Ok(Value::none_of(target.clone()));
	}
	if value.get_type().inner_type() == target {
		return Ok(value);
	}
	Ok(match (target, &value) {
		(ValueType::Float64, Value::Float32(v)) => float32_to_f64(v.value()).into_value(),
		(ValueType::Float64, Value::Int8(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Int16(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Int32(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Int64(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Int128(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint8(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint16(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint32(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint64(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint128(v)) => (*v as f64).into_value(),
		(ValueType::Int16, Value::Int8(v)) => Value::Int16(*v as i16),
		(ValueType::Int16, Value::Uint8(v)) => Value::Int16(*v as i16),
		(ValueType::Int32, Value::Int8(v)) => Value::Int32(*v as i32),
		(ValueType::Int32, Value::Int16(v)) => Value::Int32(*v as i32),
		(ValueType::Int32, Value::Uint8(v)) => Value::Int32(*v as i32),
		(ValueType::Int32, Value::Uint16(v)) => Value::Int32(*v as i32),
		(ValueType::Int64, Value::Int8(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Int16(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Int32(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Uint8(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Uint16(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Uint32(v)) => Value::Int64(*v as i64),
		(ValueType::Uint16, Value::Uint8(v)) => Value::Uint16(*v as u16),
		(ValueType::Uint32, Value::Uint8(v)) => Value::Uint32(*v as u32),
		(ValueType::Uint32, Value::Uint16(v)) => Value::Uint32(*v as u32),
		(ValueType::Uint64, Value::Uint8(v)) => Value::Uint64(*v as u64),
		(ValueType::Uint64, Value::Uint16(v)) => Value::Uint64(*v as u64),
		(ValueType::Uint64, Value::Uint32(v)) => Value::Uint64(*v as u64),
		(ValueType::Int128, Value::Int8(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Int16(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Int32(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Int64(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Uint8(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Uint16(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Uint32(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Uint64(v)) => Value::Int128(*v as i128),
		(ValueType::Uint128, Value::Uint8(v)) => Value::Uint128(*v as u128),
		(ValueType::Uint128, Value::Uint16(v)) => Value::Uint128(*v as u128),
		(ValueType::Uint128, Value::Uint32(v)) => Value::Uint128(*v as u128),
		(ValueType::Uint128, Value::Uint64(v)) => Value::Uint128(*v as u128),
		(ValueType::Float64, Value::Decimal(v)) => {
			unscaled_to_f64(v.unscaled(), 10f64.powi(i32::from(v.scale()))).into_value()
		}
		(ValueType::Utf8, Value::Enum(v)) => Value::Utf8(v.variant.clone()),
		(
			ValueType::Decimal {
				precision,
				scale,
			},
			_,
		) => widen_decimal(&value, *precision, *scale)?,
		_ => return Err(internal_error!("widen has no rule from {} to {}", value.get_type(), target)),
	})
}

fn widen_decimal(value: &Value, precision: Precision, scale: Scale) -> Result<Value, ValueError> {
	let (unscaled, from_scale) = match value {
		Value::Int8(v) => (I256::new(i128::from(*v)), 0),
		Value::Int16(v) => (I256::new(i128::from(*v)), 0),
		Value::Int32(v) => (I256::new(i128::from(*v)), 0),
		Value::Int64(v) => (I256::new(i128::from(*v)), 0),
		Value::Int128(v) => (I256::new(*v), 0),
		Value::Uint8(v) => (I256::new(i128::from(*v)), 0),
		Value::Uint16(v) => (I256::new(i128::from(*v)), 0),
		Value::Uint32(v) => (I256::new(i128::from(*v)), 0),
		Value::Uint64(v) => (I256::new(i128::from(*v)), 0),
		Value::Uint128(v) => (I256::from_words(0, *v as i128), 0),
		Value::Decimal(v) => (v.unscaled(), v.scale()),
		_ => return Err(internal_error!("widen has no decimal rule from {}", value.get_type())),
	};
	let by = scale.value() - from_scale;
	let widened = match (precision.value() <= DECIMAL128_MAX_PRECISION, i128::try_from(unscaled).ok()) {
		(true, Some(narrow)) => I256::new(rescale128(narrow, 10i128.pow(u32::from(by)))),
		_ => upscale_or_beyond(unscaled, by),
	};
	Decimal::from_parts(widened, scale.value()).map(Value::Decimal).ok_or_else(|| {
		internal_error!("widening {} to {} leaves the decimal family", value, ValueType::decimal(precision, scale))
	})
}

fn float32_to_f64(value: f32) -> f64 {
	OrderedF64::canonical(value as f64)
}

fn unscaled_to_f64(unscaled: I256, divisor: f64) -> f64 {
	i256_to_f64(unscaled) / divisor
}

fn rescale128(unscaled: i128, factor: i128) -> i128 {
	unscaled.wrapping_mul(factor)
}

fn i256_to_f64(value: I256) -> f64 {
	match i128::try_from(value).ok() {
		Some(narrow) => narrow as f64,
		None => {
			let (high, low) = value.into_words();
			high as f64 * 2f64.powi(128) + low as u128 as f64
		}
	}
}

fn upscale_or_beyond(value: I256, by: u8) -> I256 {
	unscaled::upscale(value, by).unwrap_or(if value.is_negative() {
		unscaled::BEYOND_MAX.wrapping_neg()
	} else {
		unscaled::BEYOND_MAX
	})
}

fn family_scale(view: &ColumnView) -> u8 {
	match &view.data {
		ViewData::Decimal(a) => a.scale().value(),
		_ => 0,
	}
}

macro_rules! rescale128 {
	($array:expr, $factor:expr) => {
		$array.unary::<_, Decimal128Type>(|v| rescale128(i128::from(v), $factor))
	};
}

macro_rules! rescale256 {
	($array:expr, $by:expr, |$v:ident| $wide:expr) => {
		$array.unary::<_, Decimal256Type>(|$v| unscaled_to_arrow(upscale_or_beyond($wide, $by)))
	};
}

fn family_array(column: &ArrayRef, view: &ColumnView, precision: Precision, scale: Scale) -> ArrayRef {
	let data_type = decimal_array::data_type(precision, scale);
	if let ViewData::Decimal(a) = &view.data
		&& a.data_type() == &data_type
	{
		return column.clone();
	}
	let by = scale.value() - family_scale(view);
	if precision.value() <= DECIMAL128_MAX_PRECISION {
		let factor = 10i128.pow(u32::from(by));
		let array = match &view.data {
			ViewData::Int8(a) => rescale128!(a, factor),
			ViewData::Int16(a) => rescale128!(a, factor),
			ViewData::Int32(a) => rescale128!(a, factor),
			ViewData::Int64(a) => rescale128!(a, factor),
			ViewData::Uint8(a) => rescale128!(a, factor),
			ViewData::Uint16(a) => rescale128!(a, factor),
			ViewData::Uint32(a) => rescale128!(a, factor),
			ViewData::Uint64(a) => rescale128!(a, factor),
			ViewData::Decimal(DecimalView::Decimal128(a)) => rescale128!(a, factor),
			_ => unreachable!(),
		};
		Arc::new(array.with_data_type(data_type))
	} else {
		let array = match &view.data {
			ViewData::Int8(a) => rescale256!(a, by, |v| I256::new(i128::from(v))),
			ViewData::Int16(a) => rescale256!(a, by, |v| I256::new(i128::from(v))),
			ViewData::Int32(a) => rescale256!(a, by, |v| I256::new(i128::from(v))),
			ViewData::Int64(a) => rescale256!(a, by, |v| I256::new(i128::from(v))),
			ViewData::Int128(a) => {
				wide_unary::<i128, Decimal256Type>(a, |v| unscaled_to_arrow(upscale_or_beyond(I256::new(v), by)))
			}
			ViewData::Uint8(a) => rescale256!(a, by, |v| I256::new(i128::from(v))),
			ViewData::Uint16(a) => rescale256!(a, by, |v| I256::new(i128::from(v))),
			ViewData::Uint32(a) => rescale256!(a, by, |v| I256::new(i128::from(v))),
			ViewData::Uint64(a) => rescale256!(a, by, |v| I256::new(i128::from(v))),
			ViewData::Uint128(a) => {
				wide_unary::<u128, Decimal256Type>(a, |v| {
					unscaled_to_arrow(upscale_or_beyond(I256::from_words(0, v as i128), by))
				})
			}
			ViewData::Decimal(DecimalView::Decimal128(a)) => {
				rescale256!(a, by, |v| I256::new(v))
			}
			ViewData::Decimal(DecimalView::Decimal256(a)) => rescale256!(a, by, |v| unscaled_from_arrow(v)),
			_ => unreachable!(),
		};
		Arc::new(array.with_data_type(data_type))
	}
}

pub fn compare_columns<Op: CompareOp>(
	left: &(FieldRef, ArrayRef),
	right: &(FieldRef, ArrayRef),
	fragment: Fragment,
	error_fn: impl FnOnce(Fragment, ValueType, ValueType) -> Diagnostic,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let len = match (left.1.len(), right.1.len()) {
		(l, r) if l == r => l,
		(1, r) => r,
		(l, 1) => l,
		(l, r) => return Err(length_mismatch(l, r, &fragment)),
	};
	let (left_data, left_nulls) = split_nulls(left.clone())?;
	let (right_data, right_nulls) = split_nulls(right.clone())?;
	if ColumnView::try_from(left)?.is_untyped_none() || ColumnView::try_from(right)?.is_untyped_none() {
		return Ok(none_typed(fragment.text(), ValueType::Bool, len));
	}
	let (left_type, right_type) =
		(ColumnView::try_from(&left_data)?.get_type(), ColumnView::try_from(&right_data)?.get_type());
	let Some(target) = field_compare_target((&left.0, &left_type), (&right.0, &right_type), Op::EQUALITY)? else {
		return_error!(error_fn(fragment, left_type, right_type))
	};
	if is_all_none(left_nulls.as_ref()) || is_all_none(right_nulls.as_ref()) {
		return Ok(none_typed(fragment.text(), ValueType::Bool, len));
	}
	let left_array = cast_to(left, &target)?;
	let right_array = cast_to(right, &target)?;
	let result = kernel_compare::<Op>(left_array, right_array)?;
	Ok(bool_column(fragment.text(), result, left.0.is_nullable() || right.0.is_nullable()))
}

fn kernel_compare<Op: CompareOp>(left_array: ArrayRef, right_array: ArrayRef) -> Result<BooleanArray, ValueError> {
	Ok(match (left_array.len(), right_array.len()) {
		(1, r) if r != 1 => Op::kernel(&Scalar::new(left_array), &right_array)?,
		(l, 1) if l != 1 => Op::kernel(&left_array, &Scalar::new(right_array))?,
		_ => Op::kernel(&left_array, &right_array)?,
	})
}

#[cfg(test)]
mod tests;
