// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::{
	decimal, float32_with_bitvec, float64_with_bitvec, int8_with_bitvec, int16_with_bitvec, int32_with_bitvec,
	int64_with_bitvec, int128_with_bitvec, uint8_with_bitvec, uint16_with_bitvec, uint32_with_bitvec,
	uint64_with_bitvec, uint128_with_bitvec,
};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::{decimal_array::decimals, wide_int_array::wide_at},
	value_type::ValueType,
};

fn failed(ctx: &FunctionContext, reason: String) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason,
	}
}

pub struct Abs {
	info: RoutineInfo,
}

impl Default for Abs {
	fn default() -> Self {
		Self::new()
	}
}

impl Abs {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::abs"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Abs {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Float64)
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;
		let column_type = data.get_type();

		let result_data = match &data.data {
			ViewData::Int8(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value.checked_abs().ok_or_else(|| {
							failed(
								ctx,
								format!(
									"the absolute value of {value} is out of range for {column_type}"
								),
							)
						})?);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				int8_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Int16(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value.checked_abs().ok_or_else(|| {
							failed(
								ctx,
								format!(
									"the absolute value of {value} is out of range for {column_type}"
								),
							)
						})?);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				int16_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Int32(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value.checked_abs().ok_or_else(|| {
							failed(
								ctx,
								format!(
									"the absolute value of {value} is out of range for {column_type}"
								),
							)
						})?);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				int32_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Int64(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value.checked_abs().ok_or_else(|| {
							failed(
								ctx,
								format!(
									"the absolute value of {value} is out of range for {column_type}"
								),
							)
						})?);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				int64_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Int128(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(value) = wide_at::<i128>(container, row_of(container.len(), i)) {
						data.push(value.checked_abs().ok_or_else(|| {
							failed(
								ctx,
								format!(
									"the absolute value of {value} is out of range for {column_type}"
								),
							)
						})?);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				int128_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Uint8(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				uint8_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Uint16(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				uint16_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Uint32(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				uint32_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Uint64(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				uint64_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Uint128(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(value) = wide_at::<u128>(container, row_of(container.len(), i)) {
						data.push(value);
						res_bitvec.push(true);
					} else {
						data.push(0);
						res_bitvec.push(false);
					}
				}
				uint128_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Float32(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value.abs());
						res_bitvec.push(true);
					} else {
						data.push(0.0);
						res_bitvec.push(false);
					}
				}
				float32_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Float64(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value.abs());
						res_bitvec.push(true);
					} else {
						data.push(0.0);
						res_bitvec.push(false);
					}
				}
				float64_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Decimal(container) => {
				let values = decimals(container);
				decimal(
					ctx.fragment.text(),
					container.precision(),
					container.scale(),
					(0..row_count).map(|i| values[row_of(values.len(), i)].abs()),
				)
			}
			_ => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 0,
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
						ValueType::Float32,
						ValueType::Float64,
						ValueType::DECIMAL,
					],
					actual: data.get_type(),
				});
			}
		};

		Ok(result_data)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		macro_rules! signed {
			($variant:ident, $value:expr) => {
				$value.checked_abs().map(Value::$variant).ok_or_else(|| {
					failed(
						ctx,
						format!(
							"the absolute value of {} is out of range for {}",
							$value,
							ValueType::$variant
						),
					)
				})
			};
		}
		match &args[0] {
			Value::Int8(value) => signed!(Int8, value),
			Value::Int16(value) => signed!(Int16, value),
			Value::Int32(value) => signed!(Int32, value),
			Value::Int64(value) => signed!(Int64, value),
			Value::Int128(value) => signed!(Int128, value),
			Value::Uint8(_)
			| Value::Uint16(_)
			| Value::Uint32(_)
			| Value::Uint64(_)
			| Value::Uint128(_) => Ok(args[0].clone()),
			Value::Float32(value) => Ok(Value::float32(value.value().abs())),
			Value::Float64(value) => Ok(Value::float64(value.value().abs())),
			Value::Decimal(value) => Ok(Value::Decimal(value.abs())),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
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
					ValueType::Float32,
					ValueType::Float64,
					ValueType::DECIMAL,
				],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for Abs {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
