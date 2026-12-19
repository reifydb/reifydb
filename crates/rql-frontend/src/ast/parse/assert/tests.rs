// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{ast::Ast, parse::parse},
	token::{keyword::Keyword, token::TokenKind, tokenize},
};

#[test]
fn test_assert_simple() {
	let bump = Bump::new();
	let source = "ASSERT { 1 + 1 == 2 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Assert(assert_node)) = result[0].nodes.first() else {
		panic!("not assert")
	};
	assert_eq!(assert_node.token.kind, TokenKind::Keyword(Keyword::Assert));
	assert!(assert_node.node.is_some());
	assert!(assert_node.body.is_none());
	assert!(!assert_node.expect_error);
	assert!(assert_node.message.is_none());
}

#[test]
fn test_assert_with_message() {
	let bump = Bump::new();
	let source = r#"ASSERT { x > 0 } "must be positive""#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Assert(assert_node)) = result[0].nodes.first() else {
		panic!("not assert")
	};
	assert!(assert_node.node.is_some());
	assert!(assert_node.message.is_some());
}

#[test]
fn test_assert_in_pipeline() {
	let bump = Bump::new();
	let source = "FROM users | ASSERT { count(*) > 0 } | MAP { name }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let statement = &result[0];
	assert_eq!(statement.len(), 3);
	assert!(matches!(statement[0], Ast::From(_)));
	assert!(matches!(statement[1], Ast::Assert(_)));
	assert!(matches!(statement[2], Ast::Map(_)));
}

#[test]
fn test_assert_multi_statement() {
	let bump = Bump::new();
	let source = "ASSERT { LET $x = 5; $x > 3 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Assert(assert_node)) = result[0].nodes.first() else {
		panic!("not assert")
	};
	assert!(assert_node.node.is_none());
	assert!(assert_node.body.is_some());
	assert!(!assert_node.expect_error);
	let body = assert_node.body.as_ref().unwrap();
	assert!(body.contains("LET"));
	assert!(body.contains("$x"));
}

#[test]
fn test_assert_error() {
	let bump = Bump::new();
	let source = "ASSERT ERROR { INSERT test::nonexistent [{ id: 1 }] }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Assert(assert_node)) = result[0].nodes.first() else {
		panic!("not assert")
	};
	assert!(assert_node.node.is_none());
	assert!(assert_node.body.is_some());
	assert!(assert_node.expect_error);
}

#[test]
fn test_assert_error_with_message() {
	let bump = Bump::new();
	let source = r#"ASSERT ERROR { INSERT test::nonexistent [{ id: 1 }] } "should fail""#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Assert(assert_node)) = result[0].nodes.first() else {
		panic!("not assert")
	};
	assert!(assert_node.expect_error);
	assert!(assert_node.message.is_some());
}
