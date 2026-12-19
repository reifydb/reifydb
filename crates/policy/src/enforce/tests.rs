// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;
use reifydb_rql_frontend::ast::parse_str;

use super::{compile_policy_condition, reads_row};

fn condition_reads_row(body: &str) -> bool {
	let bump = Bump::new();
	let source: Arc<str> = Arc::from(body);
	let statements = parse_str(&bump, &source).expect("policy body parses");
	let node = statements.into_iter().flat_map(|stmt| stmt.nodes).next().expect("one condition node");
	let expr = compile_policy_condition(node).expect("condition compiles").expect("node is a condition");
	reads_row(&expr)
}

#[test]
fn a_condition_on_identity_only_does_not_read_the_row() {
	assert!(!condition_reads_row("filter { $identity.kind == 'anonymous' }"));
	assert!(!condition_reads_row("filter { true }"));
	assert!(!condition_reads_row("require { $identity.kind != 'service' and true }"));
}

#[test]
fn a_condition_naming_a_column_reads_the_row() {
	assert!(condition_reads_row("filter { owner == $identity.id }"));
	assert!(condition_reads_row("require { status != 'archived' }"));
}

#[test]
fn a_column_nested_under_identity_logic_still_reads_the_row() {
	assert!(condition_reads_row("filter { $identity.kind == 'anonymous' and owner == $identity.id }"));
	assert!(condition_reads_row("filter { $identity.kind == 'anonymous' or status == 'open' }"));
	assert!(condition_reads_row("filter { not (owner == $identity.id) }"));
}

#[test]
fn a_function_call_is_treated_as_reading_the_row() {
	assert!(condition_reads_row("filter { math::abs(1) == 1 }"));
}
