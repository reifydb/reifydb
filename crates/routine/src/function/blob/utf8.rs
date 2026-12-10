// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		blob::Blob,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

pub struct BlobUtf8 {
	info: RoutineInfo,
}

impl Default for BlobUtf8 {
	fn default() -> Self {
		Self::new()
	}
}

impl BlobUtf8 {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("blob::utf8"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for BlobUtf8 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Blob
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Utf8(text) => Ok(Value::Blob(Blob::from_utf8(Fragment::internal(text)))),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for BlobUtf8 {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
