// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, value_type::ValueType};

use crate::function::text::format_bytes::format_bytes_value;

const SI_UNITS: [&str; 6] = ["B", "KB", "MB", "GB", "TB", "PB"];

pub struct FormatBytesSi {
	info: RoutineInfo,
}

impl Default for FormatBytesSi {
	fn default() -> Self {
		Self::new()
	}
}

impl FormatBytesSi {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::format_bytes_si"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for FormatBytesSi {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		format_bytes_value(ctx, &args[0], 1000.0, &SI_UNITS)
	}
}

impl Function for FormatBytesSi {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
