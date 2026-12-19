// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub(crate) fn unrepresentable(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_026".to_string(),
		rql: None,
		message: "cannot be printed as RQL".to_string(),
		label: Some(format!("found `{}`", fragment.text())),
		fragment,
		help: Some("RQL text and names have no escapes: text cannot hold both quote kinds, a name cannot hold a backtick".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn unsupported(construct: &'static str) -> Diagnostic {
	Diagnostic {
		code: "AST_027".to_string(),
		rql: None,
		message: format!("printing {construct} is not supported"),
		label: None,
		fragment: Fragment::None,
		help: None,
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
