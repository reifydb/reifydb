// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::nesting_depth::NestingDepth;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, name_length::TypeNameLength, size::TypeSize, type_spec::TypeSpec},
};

pub struct JsonObject {
	info: RoutineInfo,
}

impl Default for JsonObject {
	fn default() -> Self {
		Self::new()
	}
}

impl JsonObject {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("json::object"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for JsonObject {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		if !args.len().is_multiple_of(2) {
			return Err(RoutineError::FunctionExecutionFailed {
				function: ctx.fragment.clone(),
				reason: "json::object requires an even number of arguments (key-value pairs)"
					.to_string(),
			});
		}

		for (i, arg) in args.iter().enumerate().step_by(2) {
			if !matches!(arg, Value::Utf8(_)) {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: i,
					expected: vec![ValueType::Utf8],
					actual: TypeSpec::bare(arg.get_type()),
				});
			}
		}

		let mut fields = Vec::with_capacity(args.len() / 2);
		for pair in args.chunks_exact(2) {
			if let Value::Utf8(key) = &pair[0] {
				TypeNameLength::check(key, &ctx.fragment)?;
				fields.push((key.clone(), pair[1].clone()));
			}
		}
		TypeSize::of_fields(fields.iter().map(|(name, _)| name.as_str())).check(&ctx.fragment)?;

		NestingDepth::check(args)?;
		Ok(Value::Any(Box::new(Value::record_literal(fields))))
	}
}

impl Function for JsonObject {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Any
	}
}
