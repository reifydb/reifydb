// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer, i256};
use arrow_schema::FieldRef;
use reifydb_core::value::column::{
	factory::{
		decimal_with_bitvec, float32_with_bitvec, float64_with_bitvec, int8_with_bitvec, int16_with_bitvec,
		int32_with_bitvec, int64_with_bitvec, int128_with_bitvec, none, uint8_with_bitvec, uint16_with_bitvec,
		uint32_with_bitvec, uint64_with_bitvec, uint128_with_bitvec,
	},
	nulls::split_nulls,
};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	error::TypeError,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::{decimal_array::decimals, wide_int_array::wides},
		decimal::{Decimal, unscaled},
		is::IsNumber,
		value_type::ValueType,
	},
};

use crate::function::{
	math::{
		arith::dispatch::ensure_numeric,
		value::{bare_value_type, bridged, coerce_value, ensure_numeric_value, is_none},
	},
	support::{
		coerce::{CoerceMode, all_rows_none, bare_type, coerce_column, promote_pair, promoted_return_type},
		numeric::{finite, finite_f32},
	},
};

pub struct Power {
	info: RoutineInfo,
}

impl Default for Power {
	fn default() -> Self {
		Self::new()
	}
}

impl Power {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::power"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Power {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		if input_types.len() >= 2 {
			promote_pair(input_types[0].clone(), input_types[1].clone())
		} else {
			ValueType::Float64
		}
	}

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		promoted_return_type(&args[..args.len().min(2)])
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let (base_bare, _) = split_nulls(args[0].clone())?;
		let (exp_bare, _) = split_nulls(args[1].clone())?;
		let base_data = ColumnView::try_from(&base_bare)?;
		let exp_data = ColumnView::try_from(&exp_bare)?;
		ensure_numeric(ctx, &base_data, 0)?;
		ensure_numeric(ctx, &exp_data, 1)?;

		let base_view = ColumnView::try_from(&args[0])?;
		let exp_view = ColumnView::try_from(&args[1])?;

		let promoted = promote_pair(bare_type(&base_data), bare_type(&exp_data));
		if promoted == ValueType::Any {
			if all_rows_none(&base_view) && all_rows_none(&exp_view) {
				return Ok(none(ctx.fragment.text(), ctx.row_count));
			}
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![],
				actual: ValueType::Any,
			});
		}
		let base_cast = coerce_column(ctx, &base_view, promoted.clone(), CoerceMode::Error)?;
		let exp_cast = coerce_column(ctx, &exp_view, promoted.clone(), CoerceMode::Error)?;

		let base_inner = ColumnView::try_from(&base_cast)?;
		let exp_inner = ColumnView::try_from(&exp_cast)?;
		let base_nulls = base_inner.logical_nulls();
		let exp_nulls = exp_inner.logical_nulls();
		let base_bv = base_nulls.as_ref().map(NullBuffer::inner);
		let exp_bv = exp_nulls.as_ref().map(NullBuffer::inner);

		let overflow = || -> RoutineError {
			TypeError::NumberOutOfRange {
				target: promoted.clone(),
				fragment: ctx.fragment.clone(),
				descriptor: None,
			}
			.into()
		};

		macro_rules! run {
			($variant:ident, $factory:ident, $op:expr) => {{
				let (ViewData::$variant(b), ViewData::$variant(e)) =
					(&base_inner.data, &exp_inner.data)
				else {
					unreachable!()
				};
				let (values, bits) = pow_rows(
					ctx.row_count,
					b.values(),
					base_bv,
					e.values(),
					exp_bv,
					$op,
					&overflow,
				)?;
				$factory(ctx.fragment.text(), values, bits)
			}};
			($variant:ident, $factory:ident, $op:expr, $finite:ident) => {{
				let (ViewData::$variant(b), ViewData::$variant(e)) =
					(&base_inner.data, &exp_inner.data)
				else {
					unreachable!()
				};
				let (values, bits) = pow_rows(
					ctx.row_count,
					b.values(),
					base_bv,
					e.values(),
					exp_bv,
					$op,
					&overflow,
				)?;
				let values = values
					.into_iter()
					.map(|value| $finite(&ctx.fragment, value))
					.collect::<Result<Vec<_>, _>>()?;
				$factory(ctx.fragment.text(), values, bits)
			}};
			($variant:ident(..), $decode:ident, $build:expr, $op:expr) => {{
				let (ViewData::$variant(b), ViewData::$variant(e)) =
					(&base_inner.data, &exp_inner.data)
				else {
					unreachable!()
				};
				let (values, bits) = pow_rows(
					ctx.row_count,
					&$decode(b),
					base_bv,
					&$decode(e),
					exp_bv,
					$op,
					&overflow,
				)?;
				$build(values, bits)
			}};
		}

		macro_rules! signed_pow_op {
			() => {
				|b, e| {
					if *e < 0 {
						Some(0)
					} else {
						u32::try_from(*e).ok().and_then(|exp| b.checked_pow(exp))
					}
				}
			};
		}

		macro_rules! unsigned_pow_op {
			() => {
				|b, e| u32::try_from(*e).ok().and_then(|exp| b.checked_pow(exp))
			};
		}

		let result = match promoted {
			ValueType::Int8 => run!(Int8, int8_with_bitvec, signed_pow_op!()),
			ValueType::Int16 => run!(Int16, int16_with_bitvec, signed_pow_op!()),
			ValueType::Int32 => run!(Int32, int32_with_bitvec, signed_pow_op!()),
			ValueType::Int64 => run!(Int64, int64_with_bitvec, signed_pow_op!()),
			ValueType::Int128 => {
				let (ViewData::Int128(b), ViewData::Int128(e)) = (&base_inner.data, &exp_inner.data)
				else {
					unreachable!()
				};
				let (values, bits) = pow_rows(
					ctx.row_count,
					&wides::<i128>(b),
					base_bv,
					&wides::<i128>(e),
					exp_bv,
					signed_pow_op!(),
					&overflow,
				)?;
				int128_with_bitvec(ctx.fragment.text(), values, bits)
			}
			ValueType::Uint8 => run!(Uint8, uint8_with_bitvec, unsigned_pow_op!()),
			ValueType::Uint16 => run!(Uint16, uint16_with_bitvec, unsigned_pow_op!()),
			ValueType::Uint32 => run!(Uint32, uint32_with_bitvec, unsigned_pow_op!()),
			ValueType::Uint64 => run!(Uint64, uint64_with_bitvec, unsigned_pow_op!()),
			ValueType::Uint128 => {
				let (ViewData::Uint128(b), ViewData::Uint128(e)) = (&base_inner.data, &exp_inner.data)
				else {
					unreachable!()
				};
				let (values, bits) = pow_rows(
					ctx.row_count,
					&wides::<u128>(b),
					base_bv,
					&wides::<u128>(e),
					exp_bv,
					unsigned_pow_op!(),
					&overflow,
				)?;
				uint128_with_bitvec(ctx.fragment.text(), values, bits)
			}
			ValueType::Float32 => {
				run!(Float32, float32_with_bitvec, |b: &f32, e: &f32| Some(b.powf(*e)), finite_f32)
			}
			ValueType::Float64 => {
				run!(Float64, float64_with_bitvec, |b: &f64, e: &f64| Some(b.powf(*e)), finite)
			}
			ValueType::Decimal {
				precision,
				scale,
			} => run!(
				Decimal(..),
				decimals,
				|values, bits| decimal_with_bitvec(ctx.fragment.text(), precision, scale, values, bits),
				|b: &Decimal, e: &Decimal| match e.rescale(0) {
					Some(exponent) => exact_decimal_power(b, exponent.unscaled(), scale.value()),
					None => Decimal::from_f64(b.to_f64().powf(e.to_f64()))
						.and_then(|value| value.round_to_scale(scale.value())),
				}
				.and_then(|value| value.fits(precision.value(), scale.value()))
			),
			_ => unreachable!("promotion of numeric inputs yields a numeric type"),
		};

		Ok(result)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		ensure_numeric_value(ctx, &args[0], 0)?;
		ensure_numeric_value(ctx, &args[1], 1)?;
		let promoted = promote_pair(bare_value_type(&args[0]), bare_value_type(&args[1]));
		if promoted == ValueType::Any {
			if is_none(&args[0]) && is_none(&args[1]) {
				return Ok(Value::none());
			}
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![],
				actual: ValueType::Any,
			});
		}
		let mut cast = Vec::with_capacity(2);
		for value in &args[..2] {
			cast.push(match value {
				Value::None {
					..
				} => None,
				value => Some(coerce_value(ctx, value, &promoted)?),
			});
		}
		let (Some(base), Some(exponent)) = (&cast[0], &cast[1]) else {
			return Ok(Value::none_of(promoted));
		};
		macro_rules! signed_power {
			($variant:ident, $base:expr, $exponent:expr) => {
				match *$exponent < 0 {
					true => Some(0),
					false => u32::try_from(*$exponent)
						.ok()
						.and_then(|exponent| $base.checked_pow(exponent)),
				}
				.map(Value::$variant)
				.ok_or_else(|| out_of_range(ctx, &promoted))
			};
		}
		macro_rules! unsigned_power {
			($variant:ident, $base:expr, $exponent:expr) => {
				u32::try_from(*$exponent)
					.ok()
					.and_then(|exponent| $base.checked_pow(exponent))
					.map(Value::$variant)
					.ok_or_else(|| out_of_range(ctx, &promoted))
			};
		}
		match (base, exponent) {
			(Value::Int8(base), Value::Int8(exponent)) => signed_power!(Int8, base, exponent),
			(Value::Int16(base), Value::Int16(exponent)) => signed_power!(Int16, base, exponent),
			(Value::Int32(base), Value::Int32(exponent)) => signed_power!(Int32, base, exponent),
			(Value::Int64(base), Value::Int64(exponent)) => signed_power!(Int64, base, exponent),
			(Value::Int128(base), Value::Int128(exponent)) => signed_power!(Int128, base, exponent),
			(Value::Uint8(base), Value::Uint8(exponent)) => unsigned_power!(Uint8, base, exponent),
			(Value::Uint16(base), Value::Uint16(exponent)) => unsigned_power!(Uint16, base, exponent),
			(Value::Uint32(base), Value::Uint32(exponent)) => unsigned_power!(Uint32, base, exponent),
			(Value::Uint64(base), Value::Uint64(exponent)) => unsigned_power!(Uint64, base, exponent),
			(Value::Uint128(base), Value::Uint128(exponent)) => unsigned_power!(Uint128, base, exponent),
			(Value::Float32(base), Value::Float32(exponent)) => {
				finite_f32(&ctx.fragment, base.value().powf(exponent.value())).map(Value::float32)
			}
			(Value::Float64(base), Value::Float64(exponent)) => {
				finite(&ctx.fragment, base.value().powf(exponent.value())).map(Value::float64)
			}
			(Value::Decimal(base), Value::Decimal(exponent)) => {
				let ValueType::Decimal {
					precision,
					scale,
				} = &promoted
				else {
					return bridged(self, ctx, args);
				};
				match exponent.rescale(0) {
					Some(whole) => exact_decimal_power(base, whole.unscaled(), scale.value()),
					None => Decimal::from_f64(base.to_f64().powf(exponent.to_f64()))
						.and_then(|value| value.round_to_scale(scale.value())),
				}
				.and_then(|value| value.fits(precision.value(), scale.value()))
				.map(Value::Decimal)
				.ok_or_else(|| out_of_range(ctx, &promoted))
			}
			_ => bridged(self, ctx, args),
		}
	}
}

fn out_of_range(ctx: &FunctionContext, target: &ValueType) -> RoutineError {
	TypeError::NumberOutOfRange {
		target: target.clone(),
		fragment: ctx.fragment.clone(),
		descriptor: None,
	}
	.into()
}

fn rounds_to_zero(base: &Decimal, exponent: i128, scale: u8) -> bool {
	let magnitude = exponent as f64 * base.to_f64().abs().log10();
	magnitude < 0.5f64.log10() - f64::from(scale) - 1.0
}

fn exact_decimal_power(base: &Decimal, exponent: i256, scale: u8) -> Option<Decimal> {
	let exponent = exponent.to_i128()?;
	let Some(magnitude) = base.checked_pow(u32::try_from(exponent.unsigned_abs()).ok()?) else {
		return rounds_to_zero(base, exponent, scale).then(|| Decimal::from_parts(i256::ZERO, scale)).flatten();
	};
	if exponent >= 0 {
		return magnitude.round_to_scale(scale);
	}
	let digits = u32::from(magnitude.scale()) + u32::from(scale);
	let reciprocal = unscaled::divide_half_up(i256::ONE, magnitude.unscaled().wrapping_abs(), digits)?;
	let signed = if magnitude.is_negative() {
		reciprocal.wrapping_neg()
	} else {
		reciprocal
	};
	Decimal::from_parts(signed, scale)
}

fn pow_rows<T, F>(
	row_count: usize,
	b: &[T],
	b_bv: Option<&BooleanBuffer>,
	e: &[T],
	e_bv: Option<&BooleanBuffer>,
	op: F,
	overflow: &dyn Fn() -> RoutineError,
) -> Result<(Vec<T>, Vec<bool>), RoutineError>
where
	T: IsNumber + Clone + Default,
	F: Fn(&T, &T) -> Option<T>,
{
	fn defined<T: IsNumber>(c: &[T], bv: Option<&BooleanBuffer>, i: usize) -> bool {
		let i = row_of(c.len(), i);
		i < c.len() && bv.is_none_or(|b| b.value(i))
	}

	let mut values = Vec::with_capacity(row_count);
	let mut bits = Vec::with_capacity(row_count);

	for i in 0..row_count {
		if !defined(b, b_bv, i) || !defined(e, e_bv, i) {
			values.push(T::default());
			bits.push(false);
			continue;
		}
		let base = b.get(row_of(b.len(), i)).expect("defined row has a value");
		let exp = e.get(row_of(e.len(), i)).expect("defined row has a value");
		match op(base, exp) {
			Some(v) => {
				values.push(v);
				bits.push(true);
			}
			None => return Err(overflow()),
		}
	}

	Ok((values, bits))
}

impl Function for Power {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
