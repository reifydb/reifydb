// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{error, fmt};

use reifydb_model::{
	error::diagnostic::flow::operator::{FLOW_OPERATOR_DECLARATION_MISMATCH, flow_operator_declaration_mismatch},
	internal,
};
use reifydb_value::{
	error::{ColumnReadReason, ValueError},
	value::value_type::ValueType,
};

#[derive(Debug)]
pub enum SdkError {
	Configuration(String),

	MissingConfiguration {
		operator: &'static str,
		key: &'static str,
	},

	OperatorError(String),

	DeclarationMismatch(String),

	Serialization(String),

	InvalidInput(String),

	ColumnRead {
		column: String,
		column_type: ValueType,
		target: &'static str,
		reason: ColumnReadReason,
	},

	MemoryError(String),

	Timeout,

	NotImplemented(String),

	Internal(String),

	Other(String),

	Engine(ValueError),
}

impl fmt::Display for SdkError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			SdkError::Configuration(msg) => write!(f, "Configuration error: {}", msg),
			SdkError::MissingConfiguration {
				operator,
				key,
			} => {
				write!(f, "{operator} requires '{key}' configuration")
			}
			SdkError::OperatorError(msg) => write!(f, "State error: {}", msg),
			SdkError::DeclarationMismatch(msg) => write!(f, "{}", msg),
			SdkError::Serialization(msg) => write!(f, "Serialization error: {}", msg),
			SdkError::InvalidInput(msg) => write!(f, "Invalid input: {}", msg),
			SdkError::ColumnRead {
				column,
				column_type,
				target,
				reason,
			} => write!(f, "cannot read column {column} of {column_type} as {target}: {reason}"),
			SdkError::MemoryError(msg) => write!(f, "Memory error: {}", msg),
			SdkError::Timeout => write!(f, "Operation timeout"),
			SdkError::NotImplemented(msg) => write!(f, "Not implemented: {}", msg),
			SdkError::Internal(msg) => write!(f, "Internal error: {}", msg),
			SdkError::Other(msg) => write!(f, "{}", msg),
			SdkError::Engine(err) => write!(f, "{}", err),
		}
	}
}

impl error::Error for SdkError {}

impl SdkError {
	pub fn is_declaration_mismatch(&self) -> bool {
		match self {
			SdkError::DeclarationMismatch(_) => true,
			SdkError::Engine(err) => err.0.code == FLOW_OPERATOR_DECLARATION_MISMATCH,
			_ => false,
		}
	}
}

impl From<SdkError> for ValueError {
	fn from(err: SdkError) -> Self {
		match err {
			SdkError::Engine(err) => err,
			SdkError::DeclarationMismatch(msg) => {
				ValueError(Box::new(flow_operator_declaration_mismatch(msg)))
			}
			other => ValueError(Box::new(internal!(format!("{}", other)))),
		}
	}
}

impl From<ValueError> for SdkError {
	fn from(err: ValueError) -> Self {
		SdkError::Engine(err)
	}
}
