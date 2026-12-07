// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::{builder::ColumnBuilder, factory::date_with_bitvec, nulls::split_nulls};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	error::TypeError,
	fragment::Fragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		date::Date,
		value_type::ValueType,
	},
};

use crate::function::support::coerce::{CoerceMode, bare_type, coerce_column, option_if_any_nullable};

const INTEGER_TYPES: [ValueType; 10] = [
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
];

pub struct DateNew {
	info: RoutineInfo,
}

impl Default for DateNew {
	fn default() -> Self {
		Self::new()
	}
}

impl DateNew {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::new"),
		}
	}
}

fn ensure_integer(ctx: &FunctionContext, data: &ColumnView, argument_index: usize) -> Result<(), RoutineError> {
	let actual = bare_type(data);
	if !INTEGER_TYPES.contains(&actual) && actual != ValueType::Any {
		return Err(RoutineError::FunctionInvalidArgumentType {
			function: ctx.fragment.clone(),
			argument_index,
			expected: INTEGER_TYPES.to_vec(),
			actual,
		});
	}
	Ok(())
}

impl<'a> Routine<FunctionContext<'a>> for DateNew {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Date
	}

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		option_if_any_nullable(ValueType::Date, args)
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		for (i, arg) in args.iter().enumerate().take(3) {
			let (data, _) = split_nulls(arg.clone())?;
			ensure_integer(ctx, &ColumnView::try_from(&data)?, i)?;
		}

		let year_cast =
			coerce_column(ctx, &ColumnView::try_from(&args[0])?, ValueType::Int32, CoerceMode::Error)?;
		let year_cast = ColumnView::try_from(&year_cast)?;
		let month_cast =
			coerce_column(ctx, &ColumnView::try_from(&args[1])?, ValueType::Int32, CoerceMode::Error)?;
		let month_cast = ColumnView::try_from(&month_cast)?;
		let day_cast =
			coerce_column(ctx, &ColumnView::try_from(&args[2])?, ValueType::Int32, CoerceMode::Error)?;
		let day_cast = ColumnView::try_from(&day_cast)?;

		let (ViewData::Int32(years), ViewData::Int32(months), ViewData::Int32(days)) =
			(&year_cast.data, &month_cast.data, &day_cast.data)
		else {
			unreachable!()
		};

		let row_count = ctx.row_count;
		let mut values = Vec::with_capacity(row_count);
		let mut bits = Vec::with_capacity(row_count);

		for i in 0..row_count {
			let (yr, mr, dr) =
				(row_of(year_cast.len(), i), row_of(month_cast.len(), i), row_of(day_cast.len(), i));
			if !year_cast.is_defined(yr) || !month_cast.is_defined(mr) || !day_cast.is_defined(dr) {
				values.push(Date::default());
				bits.push(false);
				continue;
			}
			let y = *years.values().get(yr).expect("defined row has a value");
			let m = *months.values().get(mr).expect("defined row has a value");
			let d = *days.values().get(dr).expect("defined row has a value");

			let date = if m >= 1 && d >= 1 {
				Date::new(y, m as u32, d as u32)
			} else {
				None
			};
			match date {
				Some(date) => {
					values.push(date);
					bits.push(true);
				}
				None => {
					return Err(RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: format!("invalid date: {}-{}-{}", y, m, d),
					});
				}
			}
		}

		Ok(date_with_bitvec(ctx.fragment.text(), values, bits))
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		for (argument_index, arg) in args.iter().enumerate().take(3) {
			let actual = match arg {
				Value::None {
					inner,
				} => inner.clone(),
				other => other.get_type(),
			};
			if !INTEGER_TYPES.contains(&actual) && actual != ValueType::Any {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index,
					expected: INTEGER_TYPES.to_vec(),
					actual,
				});
			}
		}
		let mut parts = [None; 3];
		for (part, arg) in parts.iter_mut().zip(args) {
			*part = match arg {
				Value::None {
					..
				} => None,
				Value::Any(_) => any_part(ctx, arg)?,
				other => Some(int32_part(&ctx.fragment, other)?),
			};
		}
		let [Some(y), Some(m), Some(d)] = parts else {
			return Ok(Value::none_of(ValueType::Date));
		};
		let date = if m >= 1 && d >= 1 {
			Date::new(y, m as u32, d as u32)
		} else {
			None
		};
		date.map(Value::Date).ok_or_else(|| RoutineError::FunctionExecutionFailed {
			function: ctx.fragment.clone(),
			reason: format!("invalid date: {}-{}-{}", y, m, d),
		})
	}
}

impl Function for DateNew {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(3)
	}
}

fn any_part(ctx: &FunctionContext<'_>, value: &Value) -> Result<Option<i32>, RoutineError> {
	let mut builder = ColumnBuilder::with_capacity(value.get_type(), 1);
	builder.push_value(value.clone());
	let column = builder.finish(ctx.fragment.text());
	let cast = coerce_column(ctx, &ColumnView::try_from(&column)?, ValueType::Int32, CoerceMode::Error)?;
	match ColumnView::try_from(&cast)?.get_value(0) {
		Value::Int32(part) => Ok(Some(part)),
		Value::None {
			..
		} => Ok(None),
		_ => unreachable!(),
	}
}

fn int32_part(function: &Fragment, value: &Value) -> Result<i32, RoutineError> {
	let fitted = match value {
		Value::Int8(v) => Some(i32::from(*v)),
		Value::Int16(v) => Some(i32::from(*v)),
		Value::Int32(v) => Some(*v),
		Value::Int64(v) => i32::try_from(*v).ok(),
		Value::Int128(v) => i32::try_from(*v).ok(),
		Value::Uint8(v) => Some(i32::from(*v)),
		Value::Uint16(v) => Some(i32::from(*v)),
		Value::Uint32(v) => i32::try_from(*v).ok(),
		Value::Uint64(v) => i32::try_from(*v).ok(),
		Value::Uint128(v) => i32::try_from(*v).ok(),
		_ => None,
	};
	fitted.ok_or_else(|| {
		RoutineError::from(TypeError::NumberOutOfRange {
			target: ValueType::Int32,
			fragment: function.clone(),
			descriptor: None,
		})
	})
}
