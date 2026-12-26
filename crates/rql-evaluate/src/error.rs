// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
};

pub const TYPING_CYCLE: &str = "CALLABLE_004";

#[derive(Debug, thiserror::Error)]
pub enum EvaluateError {
	#[error("Unknown function: {name}")]
	UnknownFunction {
		name: String,
		fragment: Fragment,
	},

	#[error("function `{name}` is defined in the query and cannot be called here")]
	UserFunctionNotCallable {
		name: String,
		fragment: Fragment,
	},

	#[error("Variable '{name}' is not defined")]
	VariableNotFound {
		name: String,
	},

	#[error("Cannot reassign immutable variable '{name}'")]
	VariableIsImmutable {
		name: String,
	},

	#[error("typing `{name}` reaches a call to `{name}`")]
	TypingCycle {
		name: String,
	},
}

pub fn typing_cycle_of(error: &ValueError) -> Option<&str> {
	match error.0.code == TYPING_CYCLE {
		true => error.0.label.as_deref(),
		false => None,
	}
}

impl IntoDiagnostic for EvaluateError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			EvaluateError::UnknownFunction {
				name,
				fragment,
			} => Diagnostic {
				code: "FUNCTION_001".to_string(),
				rql: None,
				message: format!("Unknown function: {}", name),
				column: None,
				fragment,
				label: Some("unknown function".to_string()),
				help: Some("Check the function name and available functions".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EvaluateError::UserFunctionNotCallable {
				name,
				fragment,
			} => Diagnostic {
				code: "CALLABLE_006".to_string(),
				rql: None,
				message: format!(
					"function `{}` is defined in the query and cannot be called here",
					name
				),
				column: None,
				fragment,
				label: Some("call is not supported in this place".to_string()),
				help: Some(format!(
					"call `{}` in a MAP, EXTEND, PATCH or FILTER, or store its result with LET first",
					name
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EvaluateError::VariableNotFound {
				name,
			} => Diagnostic {
				code: "RUNTIME_001".to_string(),
				rql: None,
				message: format!("Variable '{}' is not defined", name),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some(format!(
					"Define the variable using 'let {} = <value>' before using it",
					name
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			EvaluateError::VariableIsImmutable {
				name,
			} => Diagnostic {
				code: "RUNTIME_003".to_string(),
				rql: None,
				message: format!("Cannot reassign immutable variable '{}'", name),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Use 'let mut $name := value' to declare a mutable variable".to_string()),
				notes: vec!["Only mutable variables can be reassigned".to_string()],
				cause: None,
				operator_chain: None,
			},
			EvaluateError::TypingCycle {
				name,
			} => Diagnostic {
				code: TYPING_CYCLE.to_string(),
				rql: None,
				message: format!("typing `{}` reaches a call to `{}`", name, name),
				column: None,
				fragment: Fragment::None,
				label: Some(name),
				help: None,
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
		}
	}
}

impl From<EvaluateError> for ValueError {
	fn from(err: EvaluateError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
