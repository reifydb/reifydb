// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::{uuid7, uuid7_with_bitvec};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::varlen_array,
	uuid::Uuid7,
	value_type::ValueType,
};
use uuid::Uuid;

pub struct UuidV7 {
	info: RoutineInfo,
}

impl Default for UuidV7 {
	fn default() -> Self {
		Self::new()
	}
}

impl UuidV7 {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("uuid::v7"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for UuidV7 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Uuid7
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		if args.iter().any(|(_, nullable)| *nullable) {
			ValueType::Option(Box::new(ValueType::Uuid7))
		} else {
			ValueType::Uuid7
		}
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		if args.is_empty() {
			let mut generated = Vec::with_capacity(ctx.row_count);
			for _ in 0..ctx.row_count {
				generated.push(Uuid7::generate(&ctx.runtime_context.clock, &ctx.runtime_context.rng));
			}
			return Ok(uuid7(ctx.fragment.text(), generated));
		}

		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;
		let nulls = data.logical_nulls();

		match &data.data {
			ViewData::Utf8 {
				container,
				..
			} => {
				let mut result = Vec::with_capacity(row_count);
				let mut res_bitvec = Vec::with_capacity(row_count);
				for i in 0..row_count {
					let src = row_of(data.len(), i);
					if nulls.as_ref().is_some_and(|nulls| nulls.is_null(src)) {
						result.push(Uuid7::default());
						res_bitvec.push(false);
						continue;
					}
					let s = varlen_array::get(container, src).unwrap();
					let parsed = Uuid::parse_str(s).map_err(|e| {
						RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!("invalid UUID string '{}': {}", s, e),
						}
					})?;
					if parsed.get_version_num() != 7 {
						return Err(RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!(
								"expected UUID v7, got v{}",
								parsed.get_version_num()
							),
						});
					}
					result.push(Uuid7::from(parsed));
					res_bitvec.push(true);
				}
				Ok(match nulls {
					Some(_) => uuid7_with_bitvec(ctx.fragment.text(), result, res_bitvec),
					None => uuid7(ctx.fragment.text(), result),
				})
			}
			_ => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: data.get_type(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let Some(arg) = args.first() else {
			return Ok(Value::Uuid7(Uuid7::generate(&ctx.runtime_context.clock, &ctx.runtime_context.rng)));
		};
		match arg {
			Value::Utf8(text) => {
				let parsed =
					Uuid::parse_str(text).map_err(|e| RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: format!("invalid UUID string '{}': {}", text, e),
					})?;
				if parsed.get_version_num() != 7 {
					return Err(RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: format!("expected UUID v7, got v{}", parsed.get_version_num()),
					});
				}
				Ok(Value::Uuid7(Uuid7::from(parsed)))
			}
			Value::None {
				inner: ValueType::Utf8,
			} => Ok(Value::none_of(ValueType::Uuid7)),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: ctx.input_types.first().cloned().unwrap_or_else(|| other.get_type()),
			}),
		}
	}
}

impl Function for UuidV7 {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Range(0, 1)
	}
}
