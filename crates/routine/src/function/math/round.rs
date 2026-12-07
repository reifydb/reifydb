// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::i256;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::{decimal, float32_with_bitvec, float64_with_bitvec, from_many, rename};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo,
	broadcast::{is_constant, row_of},
	context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	constraint::{precision::Precision, scale::Scale},
	container::decimal_array::decimals,
	decimal::{Decimal, unscaled},
	value_type::{ValueType, input_types::InputTypes},
};

use crate::function::{
	math::value::{declared_value_type, integer_to_i32, is_none},
	support::{
		coerce::read_i32,
		numeric::{finite, finite_f32},
		options::{Options, optional_return_type, unwrap_options},
	},
};

pub struct Round {
	info: RoutineInfo,
}

impl Default for Round {
	fn default() -> Self {
		Self::new()
	}
}

impl Round {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::round"),
		}
	}
}

fn round_decimal(value: &Decimal, digits: i32, precision: Precision, scale: Scale) -> Option<Decimal> {
	let scale = scale.value();
	let drop = (scale as i32).saturating_sub(digits);
	if drop <= 0 {
		return value.fits(precision.value(), scale);
	}
	let drop = drop.min(Scale::MAX.value() as i32 + 1) as u8;
	let rounded = unscaled::round_half_up(value.unscaled(), drop);
	let unscaled = if rounded == i256::ZERO {
		i256::ZERO
	} else {
		unscaled::upscale(rounded, drop)?
	};
	Decimal::from_parts(unscaled, scale)?.fits(precision.value(), scale)
}

impl<'a> Routine<FunctionContext<'a>> for Round {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Float64)
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		let bare: Vec<ValueType> = args.iter().map(|(value_type, _)| value_type.clone()).collect();
		optional_return_type(self.return_type(&bare), args)
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let unwrapped = match unwrap_options(self, ctx, args)? {
			Options::AllNone(column) => return Ok(column),
			Options::Rows(unwrapped) => unwrapped,
		};
		let val_data = ColumnView::try_from(&unwrapped.args[0])?;
		let precision_column = unwrapped.args.get(1).map(ColumnView::try_from).transpose()?;

		let row_count = ctx.row_count;

		if let Some(prec_col) = &precision_column
			&& !prec_col.get_type().is_integer()
		{
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![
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
				],
				actual: prec_col.get_type(),
			});
		}

		let fragment = ctx.fragment.clone();
		let get_precision = |row_idx: usize| -> Result<i32, RoutineError> {
			match &precision_column {
				Some(prec_col) => Ok(read_i32(&fragment, prec_col, row_idx)?.unwrap_or(0)),
				None => Ok(0),
			}
		};

		let result_data = match &val_data.data {
			ViewData::Float32(container) => {
				let mut result = Vec::with_capacity(row_count);
				let mut bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						let precision = get_precision(i)?;
						let multiplier = 10_f32.powi(precision);
						let rounded = (value * multiplier).round() / multiplier;
						result.push(if unwrapped.is_defined(i) {
							finite_f32(&ctx.fragment, rounded)?
						} else {
							0.0
						});
						bitvec.push(true);
					} else {
						result.push(0.0);
						bitvec.push(false);
					}
				}
				float32_with_bitvec(ctx.fragment.text(), result, bitvec)
			}
			ViewData::Float64(container) => {
				let mut result = Vec::with_capacity(row_count);
				let mut bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						let precision = get_precision(i)?;
						let multiplier = 10_f64.powi(precision);
						let rounded = (value * multiplier).round() / multiplier;
						result.push(if unwrapped.is_defined(i) {
							finite(&ctx.fragment, rounded)?
						} else {
							0.0
						});
						bitvec.push(true);
					} else {
						result.push(0.0);
						bitvec.push(false);
					}
				}
				float64_with_bitvec(ctx.fragment.text(), result, bitvec)
			}
			ViewData::Decimal(container) => {
				let precision = container.precision();
				let scale = container.scale();
				let mut result = Vec::with_capacity(row_count);
				let values = decimals(container);
				for i in 0..row_count {
					let value = &values[row_of(values.len(), i)];
					let rounded = round_decimal(value, get_precision(i)?, precision, scale)
						.ok_or_else(|| RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!(
								"round of {value} is out of range for {}",
								ValueType::decimal(precision, scale)
							),
						})?;
					result.push(rounded);
				}
				decimal(ctx.fragment.text(), precision, scale, result)
			}
			_ if val_data.get_type().is_number() && is_constant(val_data.len(), row_count) => {
				from_many(ctx.fragment.text(), val_data.get_value(0), row_count)
			}
			_ if val_data.get_type().is_number() => rename(unwrapped.args[0].clone(), ctx.fragment.text()),
			_ => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 0,
					expected: InputTypes::numeric().expected_at(0).to_vec(),
					actual: val_data.get_type(),
				});
			}
		};

		unwrapped.restore(result_data)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		if args.iter().any(is_none) {
			return Ok(Value::none_of(declared_value_type(ctx, 0, &args[0])));
		}
		if let Some(digits) = args.get(1)
			&& !digits.get_type().is_integer()
		{
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![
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
				],
				actual: digits.get_type(),
			});
		}
		let digits = |ctx: &FunctionContext| -> Result<i32, RoutineError> {
			match args.get(1) {
				Some(digits) => Ok(integer_to_i32(&ctx.fragment, digits)?.unwrap_or(0)),
				None => Ok(0),
			}
		};
		match &args[0] {
			Value::Float32(value) => {
				let multiplier = 10_f32.powi(digits(ctx)?);
				finite_f32(&ctx.fragment, (value.value() * multiplier).round() / multiplier)
					.map(Value::float32)
			}
			Value::Float64(value) => {
				let multiplier = 10_f64.powi(digits(ctx)?);
				finite(&ctx.fragment, (value.value() * multiplier).round() / multiplier)
					.map(Value::float64)
			}
			Value::Decimal(value) => {
				let declared = declared_value_type(ctx, 0, &args[0]);
				let rounded = match (declared.precision(), declared.scale()) {
					(Some(precision), Some(scale)) => {
						round_decimal(value, digits(ctx)?, precision, scale)
					}
					_ => None,
				};
				rounded.map(Value::Decimal).ok_or_else(|| RoutineError::FunctionExecutionFailed {
					function: ctx.fragment.clone(),
					reason: format!("round of {value} is out of range for {declared}"),
				})
			}
			other if other.get_type().is_number() => Ok(other.clone()),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: InputTypes::numeric().expected_at(0).to_vec(),
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for Round {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::AtLeast(1)
	}
}
