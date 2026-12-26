// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod ast;
pub mod explain;
pub mod explain_analyze;
pub mod logical;
pub mod tokenize;

use reifydb_routine_abi::error::{ArgumentType, RoutineError};
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{Value, value_type::ValueType},
};

const SOURCE_BYTES_MAX: usize = 256 * 1024;

pub(crate) fn check_source(source: &str) -> Result<(), String> {
	match source.len() <= SOURCE_BYTES_MAX {
		true => Ok(()),
		false => Err(format!("the source is larger than {SOURCE_BYTES_MAX} bytes")),
	}
}

fn extract_query(params: &Params, procedure: &'static str) -> Result<String, RoutineError> {
	match params {
		Params::Ordinal(args) if args.len() == 1 => match &args[0] {
			Value::Utf8(source) => {
				check_source(source).map_err(|reason| RoutineError::ProcedureExecutionFailed {
					procedure: Fragment::internal(procedure),
					reason,
				})?;
				Ok(source.as_str().to_string())
			}
			other => Err(RoutineError::ProcedureInvalidArgumentType {
				procedure: Fragment::internal(procedure),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: ArgumentType::of(other),
			}),
		},
		Params::Ordinal(args) => Err(RoutineError::ProcedureArityMismatch {
			procedure: Fragment::internal(procedure),
			expected: 1,
			actual: args.len(),
		}),
		_ => Err(RoutineError::ProcedureArityMismatch {
			procedure: Fragment::internal(procedure),
			expected: 1,
			actual: 0,
		}),
	}
}
