// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub(crate) fn break_outside_loop() -> Diagnostic {
	Diagnostic {
		code: "RUNTIME_004".to_string(),
		rql: None,
		message: "BREAK can only be used inside a loop".to_string(),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Use BREAK inside a LOOP, WHILE, or FOR block".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn continue_outside_loop() -> Diagnostic {
	Diagnostic {
		code: "RUNTIME_005".to_string(),
		rql: None,
		message: "CONTINUE can only be used inside a loop".to_string(),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Use CONTINUE inside a LOOP, WHILE, or FOR block".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn missing_input(operator: &'static str, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_015".to_string(),
		rql: None,
		message: format!("{} needs an input", operator),
		column: None,
		fragment,
		label: None,
		help: Some(format!("start the query with a source, e.g. `from ns::table {}`", operator)),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn missing_semicolon(fragment: Fragment, count: usize) -> Diagnostic {
	Diagnostic {
			code: "SYNTAX_001".to_string(),
			rql: None,
			message: format!(
				"found {} statements where only one was expected - are you missing semicolons?",
				count,
			),
			column: None,
			fragment,
			label: Some("these statements need to be separated by semicolons".to_string()),
			help: Some("Add a semicolon `;` after each statement, e.g.:\n  RUN TEST ns::test_name;\n  RUN TESTS ns".to_string()),
			notes: vec![
				"Without semicolons, multiple statements are parsed as a single compound statement".to_string(),
				"Each RUN TEST, RUN TESTS, or other top-level command should end with `;` when followed by another statement".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn internal_function_error(name: String, fragment: Fragment, details: String) -> Diagnostic {
	Diagnostic {
		code: "FUNCTION_008".to_string(),
		rql: None,
		message: format!("Internal error in function {}: {}", name, details),
		column: None,
		fragment,
		label: Some("internal error".to_string()),
		help: Some("This is an internal error - please report this issue".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn index_not_supported(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "INDEX_005".to_string(),
		rql: None,
		message: "secondary indexes are not supported yet".to_string(),
		column: None,
		fragment,
		label: Some("CREATE INDEX is parsed but cannot be executed".to_string()),
		help: Some("Use a primary key for lookups, CREATE PRIMARY KEY ON <table> { <columns> }".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
