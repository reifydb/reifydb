// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_rql_compiler::fingerprint::{request::fingerprint_request, statement::statement_fingerprints};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::procedure::rql::check_source;

pub struct RqlFingerprint {
	info: RoutineInfo,
}

impl Default for RqlFingerprint {
	fn default() -> Self {
		Self::new()
	}
}

impl RqlFingerprint {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("rql::fingerprint"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for RqlFingerprint {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Utf8(query) => {
				check_source(query).map_err(|reason| RoutineError::FunctionExecutionFailed {
					function: ctx.fragment.clone(),
					reason,
				})?;
				let source: Arc<str> = Arc::from(query.as_str());
				let statements = statement_fingerprints(&source).map_err(|e| {
					RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: format!("{e}"),
					}
				})?;
				let fps: Vec<_> = statements.iter().map(|(fingerprint, _)| *fingerprint).collect();
				Ok(Value::Utf8(fingerprint_request(&fps).to_hex()))
			}
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for RqlFingerprint {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
