// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::operator_with::{ChangesWith, DeleteTo, InsertTo, UpdateTo};
use reifydb_rql_frontend::{
	ast::{ast::Ast, parse_str},
	bump::Bump,
};
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

fn changes_with(source: &str) -> Result<ChangesWith, ValueError> {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from(source);
	let statements = parse_str(&bump, &shared_source)?;
	let Some(Ast::Changes(changes)) = statements[0].nodes.first() else {
		panic!("expected a changes node in: {source}");
	};
	Compiler::compile_changes_with(&changes.token, changes.with.as_ref())
}

fn code(source: &str) -> String {
	changes_with(source).expect_err(&format!("must be refused: {source}")).diagnostic().code
}

#[test]
fn all_thirteen_allowed_configs_compile_to_what_they_say() {
	let on = || vec!["v".to_string()];
	let table: [(&str, InsertTo, UpdateTo, Vec<String>, DeleteTo); 13] = [
		("{ delete: insert }", InsertTo::Insert, UpdateTo::Update, vec![], DeleteTo::Insert),
		("{ delete: drop }", InsertTo::Insert, UpdateTo::Update, vec![], DeleteTo::Drop),
		("{ update: insert, delete: insert }", InsertTo::Insert, UpdateTo::Insert, vec![], DeleteTo::Insert),
		("{ update: insert, delete: drop }", InsertTo::Insert, UpdateTo::Insert, vec![], DeleteTo::Drop),
		(
			"{ update: { to: insert, on: { v } }, delete: insert }",
			InsertTo::Insert,
			UpdateTo::Insert,
			on(),
			DeleteTo::Insert,
		),
		(
			"{ update: { to: insert, on: { v } }, delete: drop }",
			InsertTo::Insert,
			UpdateTo::Insert,
			on(),
			DeleteTo::Drop,
		),
		("{ update: drop, delete: insert }", InsertTo::Insert, UpdateTo::Drop, vec![], DeleteTo::Insert),
		("{ update: drop, delete: drop }", InsertTo::Insert, UpdateTo::Drop, vec![], DeleteTo::Drop),
		(
			"{ insert: drop, update: insert, delete: insert }",
			InsertTo::Drop,
			UpdateTo::Insert,
			vec![],
			DeleteTo::Insert,
		),
		(
			"{ insert: drop, update: insert, delete: drop }",
			InsertTo::Drop,
			UpdateTo::Insert,
			vec![],
			DeleteTo::Drop,
		),
		(
			"{ insert: drop, update: { to: insert, on: { v } }, delete: insert }",
			InsertTo::Drop,
			UpdateTo::Insert,
			on(),
			DeleteTo::Insert,
		),
		(
			"{ insert: drop, update: { to: insert, on: { v } }, delete: drop }",
			InsertTo::Drop,
			UpdateTo::Insert,
			on(),
			DeleteTo::Drop,
		),
		(
			"{ insert: drop, update: drop, delete: insert }",
			InsertTo::Drop,
			UpdateTo::Drop,
			vec![],
			DeleteTo::Insert,
		),
	];
	for (block, insert, update, update_on, delete) in table {
		let with = changes_with(&format!("changes with {block}"))
			.unwrap_or_else(|_| panic!("must compile: {block}"));
		assert_eq!(
			with,
			ChangesWith {
				insert,
				update,
				update_on,
				delete
			},
			"{block}"
		);
	}
}

#[test]
fn all_eleven_refused_configs_are_refused_at_compile() {
	for block in [
		"{ insert: insert, update: update, delete: delete }",
		"{ update: insert, delete: delete }",
		"{ update: { to: insert, on: { v } }, delete: delete }",
		"{ update: drop, delete: delete }",
		"{ insert: drop, update: update, delete: delete }",
		"{ insert: drop, update: update, delete: insert }",
		"{ insert: drop, update: update, delete: drop }",
		"{ insert: drop, update: insert, delete: delete }",
		"{ insert: drop, update: { to: insert, on: { v } }, delete: delete }",
		"{ insert: drop, update: drop, delete: delete }",
		"{ insert: drop, update: drop, delete: drop }",
	] {
		assert_eq!(code(&format!("changes with {block}")), "OP_004", "{block}");
	}
}

#[test]
fn no_with_block_is_refused_because_it_would_do_nothing() {
	assert_eq!(code("changes"), "OP_004");
}

#[test]
fn on_is_refused_unless_update_becomes_an_insert() {
	for block in [
		"{ update: { to: update, on: { v } }, delete: drop }",
		"{ update: { to: drop, on: { v } }, delete: drop }",
	] {
		assert_eq!(code(&format!("changes with {block}")), "OP_004", "{block}");
	}
}

#[test]
fn malformed_blocks_are_refused_with_a_syntax_error() {
	for block in [
		"{ upsert: insert }",
		"{ insert: update, delete: drop }",
		"{ insert: delete, delete: drop }",
		"{ update: delete }",
		"{ delete: update }",
		"{ update: { on: { v } } }",
		"{ update: { to: insert, on: { } } }",
		"{ update: { to: insert, on: v } }",
		"{ update: { to: insert, on: { v: 1 } } }",
		"{ update: { to: insert, when: { v } } }",
	] {
		assert!(changes_with(&format!("changes with {block}")).is_err(), "{block}");
	}
}

#[test]
fn block_and_word_forms_mean_the_same() {
	let word = changes_with("changes with { update: insert, delete: drop }").unwrap();
	let block = changes_with("changes with { update: { to: insert }, delete: { to: drop } }").unwrap();
	assert_eq!(word, block);
}

#[test]
fn knobs_read_in_any_case_like_other_keywords() {
	let upper = changes_with("CHANGES WITH { update: insert, delete: drop }").unwrap();
	assert_eq!(upper.update, UpdateTo::Insert);
	assert_eq!(upper.delete, DeleteTo::Drop);
}
