// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::bool;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{Value, column_view::ColumnView, value_type::ValueType};

pub struct IsType {
	info: RoutineInfo,
}

impl Default for IsType {
	fn default() -> Self {
		Self::new()
	}
}

impl IsType {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("is::type"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for IsType {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Bool
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let value_column = ColumnView::try_from(&args[0])?;
		let type_column = ColumnView::try_from(&args[1])?;
		let row_count = ctx.row_count;

		let target_type = match type_column.get_value(0) {
			Value::Any(boxed) => match boxed.as_ref() {
				Value::Type(t) => t.clone(),
				_ => {
					return Err(RoutineError::FunctionInvalidArgumentType {
						function: ctx.fragment.clone(),
						argument_index: 1,
						expected: vec![ValueType::Any],
						actual: boxed.get_type(),
					});
				}
			},
			Value::None {
				..
			} => ValueType::Option(Box::new(ValueType::Any)),
			other => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 1,
					expected: vec![ValueType::Any],
					actual: other.get_type(),
				});
			}
		};

		let data: Vec<bool> = (0..row_count)
			.map(|i| {
				let vtype = value_column.get_value(row_of(value_column.len(), i)).get_type();
				if target_type == ValueType::Option(Box::new(ValueType::Any)) {
					vtype.is_option()
				} else {
					!vtype.is_option() && vtype.inner_type() == target_type.inner_type()
				}
			})
			.collect();

		Ok(bool(ctx.fragment.text(), data))
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let target_type = match &args[1] {
			Value::Any(boxed) => match boxed.as_ref() {
				Value::Type(t) => t.clone(),
				_ => {
					return Err(RoutineError::FunctionInvalidArgumentType {
						function: ctx.fragment.clone(),
						argument_index: 1,
						expected: vec![ValueType::Any],
						actual: boxed.get_type(),
					});
				}
			},
			Value::None {
				..
			} => ValueType::Option(Box::new(ValueType::Any)),
			other => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 1,
					expected: vec![ValueType::Any],
					actual: other.get_type(),
				});
			}
		};
		let vtype = args[0].get_type();
		let is_match = if target_type == ValueType::Option(Box::new(ValueType::Any)) {
			vtype.is_option()
		} else {
			!vtype.is_option() && vtype.inner_type() == target_type.inner_type()
		};
		Ok(Value::Bool(is_match))
	}
}

impl Function for IsType {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}

	fn type_argument_indexes(&self) -> &[usize] {
		&[1]
	}
}
