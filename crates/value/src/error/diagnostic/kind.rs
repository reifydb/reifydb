// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{AstErrorKind, Diagnostic, FunctionErrorKind, ProcedureErrorKind, RuntimeErrorKind},
	fragment::Fragment,
};

pub(crate) fn function(kind: FunctionErrorKind, message: String, fragment: Fragment) -> Diagnostic {
	let (code, label, help) = match &kind {
		FunctionErrorKind::ArityMismatch {
			expected,
			..
		} => (
			"FUNCTION_002",
			Some("wrong number of arguments".to_string()),
			Some(format!("Provide exactly {} arguments to function {}", expected, fragment.text())),
		),
		FunctionErrorKind::TooManyArguments {
			args_max,
			..
		} => (
			"FUNCTION_003",
			Some("too many arguments".to_string()),
			Some(format!("Provide at most {} arguments to function {}", args_max.count(), fragment.text())),
		),
	};

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label,
		help,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn ast(kind: AstErrorKind, message: String, fragment: Fragment) -> Diagnostic {
	let (code, label, help) = match &kind {
		AstErrorKind::TokenizeError {
			..
		} => ("AST_001", None, Some("Check syntax and token format".to_string())),
		AstErrorKind::InvalidColumnProperty => (
			"AST_011",
			Some(format!("found `{}`", fragment.text())),
			Some("Expected one of: auto_increment, dictionary, saturation, default".to_string()),
		),
		AstErrorKind::InvalidPolicy => (
			"AST_004",
			Some(format!("found `{}`", fragment.text())),
			Some("Expected a valid policy identifier".to_string()),
		),
		AstErrorKind::UnexpectedToken {
			expected,
		} => (
			"AST_005",
			Some(format!("found `{}`", fragment.text())),
			Some(format!("Use {} instead", expected)),
		),
	};

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label,
		help,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn runtime(kind: RuntimeErrorKind, message: String) -> Diagnostic {
	let (code, help) = match &kind {
			RuntimeErrorKind::VariableNotFound { fragment } => {
				let name = fragment.text().strip_prefix('$').unwrap_or(fragment.text());
				(
					"RUNTIME_001",
					Some(format!("Define the variable using 'let {} = <value>' before using it", name)),
				)
			}
			RuntimeErrorKind::VariableIsClosure { fragment } => {
				let name = fragment.text().strip_prefix('$').unwrap_or(fragment.text());
				(
					"RUNTIME_013",
					Some(match fragment {
						Fragment::None => "Call the closure and use its result instead".to_string(),
						_ => format!("Call the closure, like '{}()', a closure value cannot be read as rows", name),
					}),
				)
			}
			RuntimeErrorKind::VariableIsDataframe { name } => (
				"RUNTIME_002",
				Some(format!(
					"Extract a scalar value from the dataframe using '${} | only()', '${} | first()', or '${} | first_or_none()'",
					name, name, name
				)),
			),
			RuntimeErrorKind::VariableIsImmutable { .. } => (
				"RUNTIME_003",
				Some("Use 'let mut $name := value' to declare a mutable variable".to_string()),
			),
			RuntimeErrorKind::MaxIterationsExceeded { .. } => (
				"RUNTIME_006",
				Some("Add a BREAK condition or use WHILE with a terminating condition".to_string()),
			),
			RuntimeErrorKind::FieldNotFound {
				variable, available, ..
			} => {
				let help = if available.is_empty() {
					format!("The variable '{}' has no fields", variable)
				} else {
					format!("Available fields: {}", available.join(", "))
				};
				("RUNTIME_009", Some(help))
			}
			RuntimeErrorKind::AppendTargetNotFrame { .. } => (
				"RUNTIME_008",
				Some("APPEND can only target Frame variables. Use a new variable name or ensure the target was created by APPEND or FROM".to_string()),
			),
			RuntimeErrorKind::AppendColumnMismatch { .. } => (
				"RUNTIME_011",
				Some("APPEND requires the new rows to have the same columns as the target.".to_string()),
			),
			RuntimeErrorKind::ConditionalBranchMismatch { .. } => (
				"RUNTIME_012",
				Some("Every branch of a conditional must produce the same columns with the same types.".to_string()),
			),
			RuntimeErrorKind::ColumnLengthMismatch { left, right, .. } => (
				"RUNTIME_014",
				Some(format!(
					"Both sides must cover the same rows; got {} and {}. A single row value is repeated to match, any other length is not.",
					left, right
				)),
			),
			RuntimeErrorKind::ExpectedSingleColumn { actual } => (
				"RUNTIME_010",
				Some(format!(
					"Expected a single-column value but got {} columns. Use field access to select one column.",
					actual
				)),
			),
		};

	let notes = match &kind {
		RuntimeErrorKind::VariableIsImmutable {
			..
		} => {
			vec!["Only mutable variables can be reassigned".to_string()]
		}
		RuntimeErrorKind::VariableIsDataframe {
			..
		} => {
			vec![
				"Dataframes must be explicitly converted to scalar values before use in expressions"
					.to_string(),
				"Use only() for exactly 1 row × 1 column dataframes".to_string(),
				"Use first() to take the first value from the first column".to_string(),
			]
		}
		RuntimeErrorKind::AppendColumnMismatch {
			existing,
			incoming,
			..
		} => vec![
			format!("existing columns: [{}]", existing.join(", ")),
			format!("incoming columns: [{}]", incoming.join(", ")),
		],
		RuntimeErrorKind::ConditionalBranchMismatch {
			expected,
			actual,
			..
		} => vec![
			format!("first branch yields: [{}]", expected.join(", ")),
			format!("this branch yields: [{}]", actual.join(", ")),
		],
		_ => vec![],
	};

	let fragment = match &kind {
		RuntimeErrorKind::VariableNotFound {
			fragment,
		} => fragment.clone(),
		RuntimeErrorKind::VariableIsClosure {
			fragment,
		} => fragment.clone(),
		RuntimeErrorKind::AppendColumnMismatch {
			fragment,
			..
		} => fragment.clone(),
		RuntimeErrorKind::ConditionalBranchMismatch {
			fragment,
			..
		} => fragment.clone(),
		RuntimeErrorKind::ColumnLengthMismatch {
			fragment,
			..
		} => fragment.clone(),
		_ => Fragment::None,
	};

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label: None,
		help,
		notes,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn procedure(kind: ProcedureErrorKind, message: String, fragment: Fragment) -> Diagnostic {
	let (code, help, label) = match &kind {
		ProcedureErrorKind::UndefinedProcedure {
			..
		} => ("PROCEDURE_004", "Check the procedure name and available procedures", "unknown procedure"),
		ProcedureErrorKind::NoRegisteredImplementation {
			..
		} => (
			"PROCEDURE_005",
			"the catalog references an extern binding that is not loaded in this binary - rebuild with the registration or drop/replace the catalog entry",
			"extern binding not loaded",
		),
	};

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label: Some(label.to_string()),
		help: Some(help.to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
