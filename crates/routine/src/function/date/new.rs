// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::column::builder::ColumnBuilder;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::{
	error::TypeError,
	fragment::Fragment,
	value::{Value, column_view::ColumnView, date::Date, value_type::ValueType},
};

use crate::function::support::coerce::{CoerceMode, coerce_column, option_if_any_nullable};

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

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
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
