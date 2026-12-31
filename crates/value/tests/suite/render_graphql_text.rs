// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{Diagnostic, render::DefaultRenderer},
	fragment::{Fragment, StatementColumn, StatementLine},
};

const CALL: &str = "CALL graphql::import($1, $2)";
const FILE: &str = "type Trade @table {\n  Huge: Huge!\n}";
const CREATED: &str = "create table demo::trade { price: huge }";

fn fragment(text: &str, start: usize, end: usize, line: u32, column: u32) -> Fragment {
	Fragment::Statement {
		source: text.into(),
		range: start as u32..end as u32,
		line: StatementLine(line),
		column: StatementColumn(column),
	}
}

fn diagnostic(code: &str, fragment: Fragment, cause: Option<Diagnostic>) -> Diagnostic {
	Diagnostic {
		code: code.to_string(),
		rql: Some(CALL.to_string()),
		message: "wrong".to_string(),
		fragment,
		cause: cause.map(Box::new),
		..Default::default()
	}
}

#[test]
fn a_graphql_error_is_drawn_on_the_graphql_text() {
	// Taking the line from the call would print an empty line, and the first `Huge` is not the wrong one.
	let rendered = DefaultRenderer::render_string(&diagnostic("GRAPHQL_002", fragment(FILE, 28, 32, 2, 9), None));
	assert!(rendered.contains("GRAPHQL\n  2 │   Huge: Huge!\n    │         ~~~~\n"), "{rendered}");
	assert!(!rendered.contains("RQL\n  2 │ \n") && !rendered.contains("CALL"), "{rendered}");
}

#[test]
fn the_cause_of_a_graphql_error_is_drawn_on_its_own_text() {
	// The cause points into the created RQL, so on the call its line and column mark a random word.
	let cause = diagnostic("CA_001", fragment(CREATED, 34, 38, 1, 35), None);
	let rendered =
		DefaultRenderer::render_string(&diagnostic("GRAPHQL_003", fragment(FILE, 0, 4, 1, 1), Some(cause)));
	assert!(rendered.contains("1 │ type Trade @table {"), "{rendered}");
	assert!(rendered.contains(&format!("1 │ {CREATED}")), "{rendered}");
	assert!(!rendered.contains("CALL"), "{rendered}");
}

#[test]
fn every_other_error_is_still_drawn_on_the_rql() {
	// A change for all errors would silently move the marks of every RQL error.
	let rendered = DefaultRenderer::render_string(&diagnostic("CA_001", fragment(FILE, 28, 32, 1, 6), None));
	assert!(rendered.contains(&format!("\nRQL\n  1 │ {CALL}")), "{rendered}");
}
