// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::flow::external::extern_library_load_failed;
use reifydb_value::error::{Diagnostic, IntoDiagnostic, ValueError};

#[derive(Debug, thiserror::Error)]
pub enum SubFlowError {
	#[error("extern operator library failed to load: {path}: {cause}")]
	LibraryLoadFailed {
		path: String,
		cause: String,
	},
}

impl IntoDiagnostic for SubFlowError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			SubFlowError::LibraryLoadFailed {
				path,
				cause,
			} => extern_library_load_failed(&path, cause),
		}
	}
}

impl From<SubFlowError> for ValueError {
	fn from(err: SubFlowError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
