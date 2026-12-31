// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
};

#[derive(Debug, thiserror::Error)]
pub enum GraphqlError {
	#[error("{message}")]
	Unreadable {
		fragment: Fragment,
		message: String,
	},

	#[error("{message}")]
	Wrong {
		fragment: Fragment,
		message: String,
	},

	#[error("the database refused {object}")]
	Refused {
		fragment: Fragment,
		object: String,
		cause: Box<ValueError>,
	},
}

impl IntoDiagnostic for GraphqlError {
	fn into_diagnostic(self) -> Diagnostic {
		let message = self.to_string();
		let (code, fragment, cause) = match self {
			GraphqlError::Unreadable {
				fragment,
				..
			} => ("GRAPHQL_001", fragment, None),
			GraphqlError::Wrong {
				fragment,
				..
			} => ("GRAPHQL_002", fragment, None),
			GraphqlError::Refused {
				fragment,
				cause,
				..
			} => ("GRAPHQL_003", fragment, Some(cause.0)),
		};
		Diagnostic {
			code: code.to_string(),
			message,
			fragment,
			cause,
			..Default::default()
		}
	}
}
