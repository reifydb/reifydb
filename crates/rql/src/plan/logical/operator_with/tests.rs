// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;
use reifydb_rql_frontend::ast::{ast::Ast, parse_str};

use crate::plan::logical::Compiler;

#[test]
fn an_aggregate_with_a_with_clause_after_its_by_clause_is_rejected() {
	let bump = Bump::new();
	let source = "AGGREGATE { count(value) } BY { slot } WITH { drop: 1m }";
	let shared_source: Arc<str> = Arc::from(source);
	let mut result = parse_str(&bump, &shared_source).unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert!(
		Compiler::compile_aggregate_with(aggregate.with.as_ref()).is_err(),
		"expected error: AGGREGATE takes no WITH clause"
	);
}

#[test]
fn test_distinct_with_drop_duration_only_is_rejected() {
	let bump = Bump::new();
	let source = "DISTINCT { x } WITH { drop: 1h }";
	let shared_source: Arc<str> = Arc::from(source);
	let mut result = parse_str(&bump, &shared_source).unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Distinct(distinct)) = result.nodes.first() else {
		panic!("Expected Distinct operator");
	};
	assert!(
		Compiler::compile_distinct_with(distinct.with.as_ref()).is_err(),
		"expected error: DISTINCT takes no WITH clause"
	);
}

#[test]
fn test_distinct_with_drop_full_config_is_rejected() {
	let bump = Bump::new();
	let source = "DISTINCT { x } WITH { drop: 5m, on: updated }";
	let shared_source: Arc<str> = Arc::from(source);
	let mut result = parse_str(&bump, &shared_source).unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Distinct(distinct)) = result.nodes.first() else {
		panic!("Expected Distinct operator");
	};
	assert!(
		Compiler::compile_distinct_with(distinct.with.as_ref()).is_err(),
		"expected error: DISTINCT takes no WITH clause"
	);
}

#[test]
fn test_distinct_with_unknown_key_errors() {
	let bump = Bump::new();
	let source = "DISTINCT { x } WITH { unknown: 'foo' }";
	let shared_source: Arc<str> = Arc::from(source);
	let mut result = parse_str(&bump, &shared_source).unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Distinct(distinct)) = result.nodes.first() else {
		panic!("Expected Distinct operator");
	};
	assert!(
		Compiler::compile_distinct_with(distinct.with.as_ref()).is_err(),
		"expected error for unknown WITH key"
	);
}
