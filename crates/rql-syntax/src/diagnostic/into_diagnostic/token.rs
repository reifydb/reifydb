// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

use crate::ast::parse::statement_count::StatementCount;

pub(crate) fn tokenize_error(message: String) -> Diagnostic {
	Diagnostic {
		code: "AST_001".to_string(),
		rql: None,
		message: format!("tokenizer error: {}", message),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check syntax and token format".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn unexpected_eof() -> Diagnostic {
	Diagnostic {
		code: "AST_002".to_string(),
		rql: None,
		message: "Unexpected end of file".to_string(),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Complete the statement".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn expected_identifier(fragment: Fragment) -> Diagnostic {
	let value = fragment.text();
	let label = Some(format!("found `{}`", value));
	Diagnostic {
		code: "AST_003".to_string(),
		rql: None,
		message: "unexpected token: expected `identifier`".to_string(),
		column: None,
		fragment,
		label,
		help: Some("expected token of type `identifier`".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn unexpected_token(expected: String, fragment: Fragment) -> Diagnostic {
	let value = fragment.text();
	let message = format!("Unexpected token: expected {}, got {}", expected, value);
	let label = Some(format!("found `{}`", value));
	Diagnostic {
		code: "AST_005".to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label,
		help: Some(format!("Use {} instead", expected)),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn unsupported_token(fragment: Fragment) -> Diagnostic {
	let value = fragment.text();
	let message = format!("Unsupported token: {}", value);
	let label = Some(format!("found `{}`", value));
	Diagnostic {
		code: "AST_006".to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label,
		help: Some("This token is not supported in this context".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn unsupported_ast_node(node_type: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_009".to_string(),
		rql: None,
		message: format!("unsupported query syntax: {}", node_type),
		fragment,
		label: Some("not supported in this context".to_string()),
		help: Some("This syntax is not yet supported or may be invalid in this context".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn too_many_statements(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_028".to_string(),
		rql: None,
		message: format!("an RQL text may have at most {} statements", StatementCount::MAX.statements()),
		fragment,
		label: Some("one statement too many".to_string()),
		help: Some("Split the text into several requests".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn depth_max_exceeded(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_010".to_string(),
		rql: None,
		message: "maximum nesting depth exceeded".to_string(),
		fragment,
		label: Some("expression is too deeply nested".to_string()),
		help: Some("Reduce the nesting depth of your expression".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn take_negative_value(fragment: Fragment) -> Diagnostic {
	let value = fragment.text().to_string();
	Diagnostic {
		code: "TAKE_001".to_string(),
		rql: None,
		message: format!("TAKE operator requires non-negative value, got {}", value),
		column: None,
		fragment,
		label: Some("negative value not allowed".to_string()),
		help: Some("Use a positive number to limit results, or 0 to return no rows".to_string()),
		notes: vec![
			"TAKE operator limits the number of rows returned from a query".to_string(),
			"Negative values are not meaningful in this context".to_string(),
			"Valid examples: TAKE 10, TAKE 0, TAKE 100".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}
