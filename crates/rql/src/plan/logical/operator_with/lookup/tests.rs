// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::operator_with::{Emit, LookupWith};
use reifydb_rql_frontend::{
	ast::{ast::Ast, parse_str},
	bump::Bump,
};
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::plan::logical::Compiler;

fn lookup_with(source: &str) -> Result<LookupWith, ValueError> {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from(source);
	let statements = parse_str(&bump, &shared_source)?;
	let Some(Ast::Lookup(lookup)) = statements[0].nodes.first() else {
		panic!("expected a lookup node in: {source}");
	};
	Compiler::compile_lookup_with(lookup.with.as_ref())
}

fn lookup(with: &str) -> String {
	format!("inner lookup {{ from orders }} as o using (id, o.user_id){with}")
}

fn code(source: &str) -> String {
	lookup_with(source).expect_err(&format!("must be rejected: {source}")).diagnostic().code
}

#[test]
fn forget_left_is_kept() {
	let with = lookup_with(&lookup(" with { emit: false, forget: { left: 10s } }")).unwrap();
	let forget = with.forget.expect("forget must be set");
	assert_eq!(forget, Duration::from_seconds(10).unwrap());
}

#[test]
fn left_lookup_takes_the_same_forget() {
	let with = lookup_with(
		"left lookup { from orders } as o using (id, o.user_id) with { emit: false, forget: { left: 1h } }",
	)
	.unwrap();
	assert_eq!(with.forget.unwrap(), Duration::from_hours(1).unwrap());
}

#[test]
fn drop_and_forget_parse_into_their_own_fields() {
	let with = lookup_with(&lookup(" with { drop: { left: 10s }, forget: { left: 1h } }")).unwrap();
	assert_eq!(with.drop, Some(Duration::from_seconds(10).unwrap()));
	assert_eq!(with.forget, Some(Duration::from_hours(1).unwrap()));

	let drop_only = lookup_with(&lookup(" with { drop: { left: 10s } }")).unwrap();
	assert_eq!(drop_only.drop, Some(Duration::from_seconds(10).unwrap()));
	assert!(drop_only.forget.is_none(), "a drop alone must never free stored rows");
	assert_eq!(code(&lookup(" with { drop: { right: 10s } }")), "AST_005");
}

#[test]
fn a_forget_below_the_drop_is_refused_at_the_forget_key() {
	for with in [
		" with { drop: { left: 1h }, forget: { left: 10s } }",
		" with { forget: { left: 10s }, drop: { left: 1h } }",
	] {
		let err = lookup_with(&lookup(with)).expect_err(&format!("must be refused: {with}"));
		assert_eq!(err.code, "FLOW_081", "wrong diagnostic for: {with}");
		assert_eq!(err.fragment.text(), "forget", "wrong span for: {with}");
	}
	assert!(lookup_with(&lookup(" with { drop: { left: 1h }, forget: { left: 1h } }")).is_ok());
}

#[test]
fn missing_with_leaves_forget_unset() {
	let with = lookup_with(&lookup("")).unwrap();
	assert!(with.forget.is_none());
}

#[test]
fn empty_forget_block_is_ast_005() {
	assert_eq!(code(&lookup(" with { forget: { } }")), "AST_005");
}

#[test]
fn forget_right_is_rejected() {
	assert_eq!(code(&lookup(" with { forget: { left: 10s, right: 10s } }")), "AST_005");
	assert_eq!(code(&lookup(" with { forget: { right: 10s } }")), "AST_005");
}

#[test]
fn join_only_keys_are_rejected() {
	for key in ["snapshot: true", "latest: true", "earliest: true"] {
		let source = lookup(&format!(" with {{ forget: {{ left: 10s }}, {key} }}"));
		assert_eq!(code(&source), "AST_005", "wrong diagnostic for: {source}");
	}
}

#[test]
fn a_rejected_key_points_at_that_key() {
	let err = lookup_with(&lookup(" with { forget: { left: 10s }, snapshot: true }")).unwrap_err();
	assert_eq!(err.fragment.text(), "snapshot");
}

#[test]
fn forget_shorthand_is_rejected() {
	assert_eq!(code(&lookup(" with { forget: 10s }")), "AST_005");
}

#[test]
fn non_positive_forget_is_rejected() {
	assert!(lookup_with(&lookup(" with { forget: { left: 0s } }")).is_err());
}

#[test]
fn emit_takes_a_boolean_or_a_positive_duration() {
	assert_eq!(lookup_with(&lookup(" with { emit: true }")).unwrap().emit, Emit::On);
	assert_eq!(lookup_with(&lookup(" with { emit: false }")).unwrap().emit, Emit::Off);
	assert_eq!(
		lookup_with(&lookup(" with { emit: 1s }")).unwrap().emit,
		Emit::After(Duration::from_seconds(1).unwrap())
	);
	assert_eq!(lookup_with(&lookup("")).unwrap().emit, Emit::On, "re-emit is the default");
}

#[test]
fn emit_refuses_a_zero_duration() {
	assert!(lookup_with(&lookup(" with { emit: 0s }")).is_err());
}

#[test]
fn an_emit_off_lookup_is_exact_unless_it_opts_out() {
	assert!(lookup_with(&lookup(" with { emit: false }")).unwrap().exact);
	assert!(!lookup_with(&lookup(" with { emit: false, exact: false }")).unwrap().exact);
	assert!(!lookup_with(&lookup("")).unwrap().exact, "a re-emitting lookup is never exact");
	assert!(!lookup_with(&lookup(" with { emit: 1s }")).unwrap().exact, "a delayed lookup is never exact");
}

#[test]
fn exact_true_with_emit_false_is_kept() {
	let with = lookup_with(&lookup(" with { emit: false, exact: true }")).unwrap();
	assert!(with.exact);
	assert_eq!(with.emit, Emit::Off);
	assert!(lookup_with(&lookup(" with { exact: true, emit: false }")).unwrap().exact, "key order must not matter");
}

#[test]
fn exact_with_any_other_emit_is_refused_at_the_exact_key() {
	for emit in ["", "emit: true, ", "emit: 1s, "] {
		let source = lookup(&format!(" with {{ {emit}exact: true }}"));
		let err = lookup_with(&source).expect_err(&format!("must be refused: {source}"));
		assert_eq!(err.fragment.text(), "exact", "wrong span for: {source}");
		assert!(err.to_string().contains("emit: false"), "the error must say why: {err}");
	}
}

#[test]
fn exact_false_is_accepted_with_any_emit() {
	assert!(!lookup_with(&lookup(" with { emit: true, exact: false }")).unwrap().exact);
}

#[test]
fn exact_takes_only_a_boolean() {
	assert_eq!(code(&lookup(" with { emit: false, exact: 1s }")), "AST_005");
}
