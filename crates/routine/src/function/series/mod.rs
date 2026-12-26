// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_routine_abi::{
	Arity, GeneratedRows, Generator, Routine, RoutineInfo, context::GeneratorContext, error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

pub struct GenerateSeries {
	info: RoutineInfo,
}

impl Default for GenerateSeries {
	fn default() -> Self {
		Self::new()
	}
}

impl GenerateSeries {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("series::generate"),
		}
	}
}

impl<'a> Routine<GeneratorContext<'a>> for GenerateSeries {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(&self, ctx: &mut GeneratorContext<'a>, args: &[Value]) -> Result<Vec<Row>, RoutineError> {
		Ok(self.stream(ctx, args)?.collect())
	}
}

fn generate_bound(ctx: &GeneratorContext, value: &Value, name: &str) -> Result<i32, RoutineError> {
	let reason = match value {
		Value::None {
			inner,
		} if is_integer(inner) => "must not be none",
		other => match narrow(other) {
			Some(Ok(bound)) => return Ok(bound),
			Some(Err(number)) => {
				return Err(RoutineError::FunctionExecutionFailed {
					function: ctx.fragment.clone(),
					reason: format!("{number} is out of range for Int4"),
				});
			}
			None => "must be an integer",
		},
	};
	Err(RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason: format!("{name} parameter {reason}"),
	})
}

fn is_integer(value_type: &ValueType) -> bool {
	matches!(
		value_type,
		ValueType::Int8
			| ValueType::Int16 | ValueType::Int32
			| ValueType::Int64 | ValueType::Int128
			| ValueType::Uint8 | ValueType::Uint16
			| ValueType::Uint32 | ValueType::Uint64
			| ValueType::Uint128
	)
}

fn narrow(value: &Value) -> Option<Result<i32, String>> {
	let narrowed = match value {
		Value::Int8(v) => Ok(i32::from(*v)),
		Value::Int16(v) => Ok(i32::from(*v)),
		Value::Int32(v) => Ok(*v),
		Value::Int64(v) => i32::try_from(*v).map_err(|_| v.to_string()),
		Value::Int128(v) => i32::try_from(*v).map_err(|_| v.to_string()),
		Value::Uint8(v) => Ok(i32::from(*v)),
		Value::Uint16(v) => Ok(i32::from(*v)),
		Value::Uint32(v) => i32::try_from(*v).map_err(|_| v.to_string()),
		Value::Uint64(v) => i32::try_from(*v).map_err(|_| v.to_string()),
		Value::Uint128(v) => i32::try_from(*v).map_err(|_| v.to_string()),
		_ => return None,
	};
	Some(narrowed)
}

fn series_row(value: i32) -> Row {
	Row::new(Default::default(), [Value::Int32(value)].into_iter().collect())
}

impl Generator for GenerateSeries {
	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}

	fn stream(&self, ctx: &mut GeneratorContext<'_>, args: &[Value]) -> Result<GeneratedRows, RoutineError> {
		let start_value = generate_bound(ctx, &args[0], "start")?;
		let end_value = generate_bound(ctx, &args[1], "end")?;

		Ok(Box::new((start_value..=end_value).map(series_row)))
	}

	fn output(&self, _call: &Fragment, _input_types: &[TypeSpec]) -> Vec<(String, TypeSpec)> {
		vec![("value".to_string(), TypeSpec::bare(ValueType::Int32))]
	}
}
