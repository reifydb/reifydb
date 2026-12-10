// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};
use sha2::{Digest, Sha256};

pub struct CryptoSha256 {
	info: RoutineInfo,
}

impl Default for CryptoSha256 {
	fn default() -> Self {
		Self::new()
	}
}

impl CryptoSha256 {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("crypto::sha256"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for CryptoSha256 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Utf8(text) => Ok(Value::Utf8(
				Sha256::digest(text.as_bytes()).iter().map(|b| format!("{b:02x}")).collect::<String>(),
			)),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for CryptoSha256 {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
