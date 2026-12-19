// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{ast::Ast, parse::Parser},
	token::tokenize,
};

#[test]
fn test_grant_basic() {
	let bump = Bump::new();
	let source = "GRANT analyst TO alice";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let grant = match node {
		Ast::Grant(g) => g,
		_ => panic!("expected Grant"),
	};
	assert_eq!(grant.role.text(), "analyst");
	assert_eq!(grant.user.text(), "alice");
}

#[test]
fn test_revoke_basic() {
	let bump = Bump::new();
	let source = "REVOKE analyst FROM alice";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let revoke = match node {
		Ast::Revoke(r) => r,
		_ => panic!("expected Revoke"),
	};
	assert_eq!(revoke.role.text(), "analyst");
	assert_eq!(revoke.user.text(), "alice");
}
