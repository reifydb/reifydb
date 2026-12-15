// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::io::fs::FsError;
use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
};
use vortex_error::VortexError;

#[derive(Debug, thiserror::Error)]
pub enum StoreColumnError {
	#[error("{operation}: column '{name}' not in schema")]
	ColumnNotInSchema {
		operation: &'static str,
		name: String,
	},

	#[error("persist: failed to serialize column block: {reason}")]
	PersistSerialize {
		reason: String,
	},

	#[error("persist: failed to deserialize column block: {reason}")]
	PersistDeserialize {
		reason: String,
	},

	#[error("persist: unsupported column block format version {version}")]
	PersistVersionUnsupported {
		version: u16,
	},

	#[error("{operation}: vortex failed: {reason}")]
	Vortex {
		operation: &'static str,
		reason: String,
	},

	#[error("persist: column '{column}' is stored as {stored} but its field type reads as {expected}")]
	DTypeMismatch {
		column: String,
		stored: String,
		expected: String,
	},

	#[error("{operation}: {source}")]
	Fs {
		operation: &'static str,
		source: FsError,
	},
}

impl From<StoreColumnError> for ValueError {
	fn from(err: StoreColumnError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

impl IntoDiagnostic for StoreColumnError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			StoreColumnError::ColumnNotInSchema {
				operation,
				name,
			} => Diagnostic {
				code: "COL_003".to_string(),
				rql: None,
				message: format!("{operation}: column '{name}' not in schema"),
				column: None,
				fragment: Fragment::None,
				label: Some("column not found".to_string()),
				help: Some("Verify the column name matches the block's schema".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			StoreColumnError::PersistSerialize {
				reason,
			} => Diagnostic {
				code: "COL_018".to_string(),
				rql: None,
				message: format!("persist: failed to serialize column block: {reason}"),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: None,
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			StoreColumnError::PersistDeserialize {
				reason,
			} => Diagnostic {
				code: "COL_019".to_string(),
				rql: None,
				message: format!("persist: failed to deserialize column block: {reason}"),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: None,
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			StoreColumnError::PersistVersionUnsupported {
				version,
			} => Diagnostic {
				code: "COL_020".to_string(),
				rql: None,
				message: format!("persist: unsupported column block format version {version}"),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("the column block was written by an incompatible version of ReifyDB"
					.to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			StoreColumnError::Vortex {
				operation,
				reason,
			} => Diagnostic {
				code: "COL_021".to_string(),
				rql: None,
				message: format!("{operation}: vortex failed: {reason}"),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: None,
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			StoreColumnError::DTypeMismatch {
				column,
				stored,
				expected,
			} => Diagnostic {
				code: "COL_023".to_string(),
				rql: None,
				message: format!(
					"persist: column '{column}' is stored as {stored} but its field type reads as {expected}"
				),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("the column block was written with a different type mapping".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			StoreColumnError::Fs {
				operation,
				source,
			} => Diagnostic {
				code: "COL_024".to_string(),
				rql: None,
				message: format!("{operation}: {source}"),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: None,
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
		}
	}
}

pub(crate) struct VortexOperation {
	operation: &'static str,
}

pub(crate) struct FsOperation {
	operation: &'static str,
}

pub(crate) fn vortex(operation: &'static str) -> VortexOperation {
	VortexOperation {
		operation,
	}
}

pub(crate) fn fs(operation: &'static str) -> FsOperation {
	FsOperation {
		operation,
	}
}

impl VortexOperation {
	pub(crate) fn into_error(self, err: VortexError) -> ValueError {
		StoreColumnError::Vortex {
			operation: self.operation,
			reason: err.to_string(),
		}
		.into()
	}
}

impl FsOperation {
	pub(crate) fn into_error(self, source: FsError) -> ValueError {
		StoreColumnError::Fs {
			operation: self.operation,
			source,
		}
		.into()
	}
}
