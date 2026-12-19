// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, query::AstWindowKind},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_parse_tumbling_time_window() {
	let bump = Bump::new();
	let source = r#"window tumbling { count(*) } with { duration: 5m }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let Some(Ast::Window(window)) = result[0].nodes.first() else {
		panic!("not window")
	};

	assert_eq!(window.kind, AstWindowKind::Tumbling);
	assert_eq!(window.with.as_ref().unwrap().entries.len(), 1);
	assert_eq!(window.with.as_ref().unwrap().entries[0].key.word(), Some("duration"));
	assert_eq!(window.aggregations.len(), 1);
}

#[test]
fn test_parse_sliding_window() {
	let bump = Bump::new();
	let source = r#"window sliding { count(*), avg(value) } with { duration: 5m, slide: 1m }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let Some(Ast::Window(window)) = result[0].nodes.first() else {
		panic!("not window")
	};

	assert_eq!(window.kind, AstWindowKind::Sliding);
	assert_eq!(window.with.as_ref().unwrap().entries.len(), 2);
	assert_eq!(window.aggregations.len(), 2);
}

#[test]
fn test_parse_tumbling_grouped_window() {
	let bump = Bump::new();
	let source = r#"window tumbling { count(*) } with { duration: 1h } by { user_id }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let Some(Ast::Window(window)) = result[0].nodes.first() else {
		panic!("not window")
	};

	assert_eq!(window.kind, AstWindowKind::Tumbling);
	assert_eq!(window.with.as_ref().unwrap().entries.len(), 1);
	assert_eq!(window.group_by.len(), 1);
	assert_eq!(window.aggregations.len(), 1);
}

#[test]
fn test_parse_window_by_then_with() {
	let bump = Bump::new();
	let source = r#"window tumbling { count(*) } by { user_id, region } with { duration: 1h }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let Some(Ast::Window(window)) = result[0].nodes.first() else {
		panic!("not window")
	};

	assert_eq!(window.kind, AstWindowKind::Tumbling);
	assert_eq!(window.with.as_ref().unwrap().entries.len(), 1);
	assert_eq!(window.group_by.len(), 2);
	assert_eq!(window.aggregations.len(), 1);
}

#[test]
fn test_parse_sliding_multiple_aggregations_and_grouping() {
	let bump = Bump::new();
	let source = r#"window sliding { count(*), sum(amount), avg(price) } with { duration: 30m, slide: 5m } by { customer_id, product_category }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let Some(Ast::Window(window)) = result[0].nodes.first() else {
		panic!("not window")
	};

	assert_eq!(window.kind, AstWindowKind::Sliding);
	assert_eq!(window.with.as_ref().unwrap().entries.len(), 2);
	assert_eq!(window.group_by.len(), 2);
	assert_eq!(window.aggregations.len(), 3);
}

#[test]
fn test_parse_rolling_time_window() {
	let bump = Bump::new();
	let source = r#"window rolling { sum(amount) } with { duration: 5m }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let Some(Ast::Window(window)) = result[0].nodes.first() else {
		panic!("not window")
	};

	assert_eq!(window.kind, AstWindowKind::Rolling);
	assert_eq!(window.with.as_ref().unwrap().entries.len(), 1);
	assert_eq!(window.with.as_ref().unwrap().entries[0].key.word(), Some("duration"));
	assert_eq!(window.aggregations.len(), 1);
}

#[test]
fn test_parse_session_window() {
	let bump = Bump::new();
	let source = r#"window session { count(*) } with { gap: 10m } by { user_id }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let Some(Ast::Window(window)) = result[0].nodes.first() else {
		panic!("not window")
	};

	assert_eq!(window.kind, AstWindowKind::Session);
	assert_eq!(window.with.as_ref().unwrap().entries.len(), 1);
	assert_eq!(window.with.as_ref().unwrap().entries[0].key.word(), Some("gap"));
	assert_eq!(window.group_by.len(), 1);
	assert_eq!(window.aggregations.len(), 1);
}

#[test]
fn test_parse_bare_window_is_error() {
	let bump = Bump::new();
	let source = r#"window { count(*) } with { duration: 5m }"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let err = parser.parse().unwrap_err();
	let msg = err.to_string();

	assert!(
		msg.contains("window kind (tumbling, sliding, rolling, session)"),
		"expected error about missing window kind, got: {msg}"
	);
}
