// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{IntoDiagnostic, ValueError},
	fragment::Fragment,
};

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum PrintError {
	#[error("cannot be printed as RQL: {fragment:?}")]
	Unrepresentable {
		fragment: Fragment,
	},
	#[error("printing {construct} is not supported")]
	Unsupported {
		construct: &'static str,
	},
}

impl From<PrintError> for ValueError {
	fn from(err: PrintError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
