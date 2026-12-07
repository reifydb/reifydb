// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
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
	container::decimal_array::decimals,
	decimal::Decimal,
	value_type::{ValueType, input_types::InputTypes},
};

use crate::function::math::value::declared_value_type;

pub struct Floor {
	info: RoutineInfo,
}

impl Default for Floor {
	fn default() -> Self {
		Self::new()
	}
}

impl Floor {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::floor"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Floor {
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

		let result_data = match &data.data {
			ViewData::Float32(container) => {
				let mut data = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					if let Some(&value) = container.values().get(row_of(container.len(), i)) {
						data.push(value.floor());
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
						data.push(value.floor());
						res_bitvec.push(true);
					} else {
						data.push(0.0);
						res_bitvec.push(false);
					}
				}
				float64_with_bitvec(ctx.fragment.text(), data, res_bitvec)
			}
			ViewData::Decimal(container) => {
				let precision = container.precision();
				let scale = container.scale();
				let mut data = Vec::with_capacity(row_count);
				let values = decimals(container);
				for i in 0..row_count {
					let value = &values[row_of(values.len(), i)];
					let rounded = Decimal::from_parts(value.floor(), 0)
						.and_then(|rounded| rounded.fits(precision.value(), scale.value()))
						.ok_or_else(|| RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!(
								"floor of {value} is out of range for {}",
								ValueType::decimal(precision, scale)
							),
						})?;
					data.push(rounded);
				}
				decimal(ctx.fragment.text(), precision, scale, data)
			}
			_ if data.get_type().is_number() && is_constant(data.len(), row_count) => {
				from_many(ctx.fragment.text(), data.get_value(0), row_count)
			}
			_ if data.get_type().is_number() => rename(args[0].clone(), ctx.fragment.text()),
			_ => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 0,
					expected: InputTypes::numeric().expected_at(0).to_vec(),
					actual: data.get_type(),
				});
			}
		};

		Ok(result_data)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Float32(value) => Ok(Value::float32(value.value().floor())),
			Value::Float64(value) => Ok(Value::float64(value.value().floor())),
			Value::Decimal(value) => {
				let declared = declared_value_type(ctx, 0, &args[0]);
				let fitted = match (declared.precision(), declared.scale()) {
					(Some(precision), Some(scale)) => Decimal::from_parts(value.floor(), 0)
						.and_then(|rounded| rounded.fits(precision.value(), scale.value())),
					_ => None,
				};
				fitted.map(Value::Decimal).ok_or_else(|| RoutineError::FunctionExecutionFailed {
					function: ctx.fragment.clone(),
					reason: format!("floor of {value} is out of range for {declared}"),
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

impl Function for Floor {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
