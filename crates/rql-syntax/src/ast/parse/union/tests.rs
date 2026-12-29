// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::{
	ast::{
		ast::{Ast, dml::AstUnion, query::AstFrom},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_union_query_basic() {
	let source = "union { from test::orders }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let node = result.nodes.first().unwrap();
	if let Ast::Union(AstUnion {
		with,
		..
	}) = node
	{
		let first_node = with.statement.nodes.first().expect("Expected node in subquery");
		if let Ast::From(AstFrom::Source {
			source,
			..
		}) = first_node
		{
			assert_eq!(source.namespace[0].text(), "test");
			assert_eq!(source.name.text(), "orders");
		} else {
			panic!("Expected From node in subquery");
		}
	} else {
		panic!("Expected Union");
	}
}

#[test]
fn test_union_query_with_from() {
	let source = "from test::source1 union { from test::source2 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let statement = &result[0];
	assert_eq!(statement.nodes.len(), 2);

	assert!(matches!(statement.nodes[0], Ast::From(_)));

	if let Ast::Union(AstUnion {
		with,
		..
	}) = &statement.nodes[1]
	{
		let first_node = with.statement.nodes.first().expect("Expected node in subquery");
		if let Ast::From(AstFrom::Source {
			source,
			..
		}) = first_node
		{
			assert_eq!(source.namespace[0].text(), "test");
			assert_eq!(source.name.text(), "source2");
		} else {
			panic!("Expected From node in subquery");
		}
	} else {
		panic!("Expected Union");
	}
}

#[test]
fn test_union_query_chained() {
	let source = "from test::source1 union { from test::source2 } union { from test::source3 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let statement = &result[0];
	assert_eq!(statement.nodes.len(), 3);

	assert!(matches!(statement.nodes[0], Ast::From(_)));
	assert!(matches!(statement.nodes[1], Ast::Union(AstUnion { .. })));
	assert!(matches!(statement.nodes[2], Ast::Union(AstUnion { .. })));
}

#[test]
fn test_union_query_without_ttl() {
	let source = "union { from test::orders }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let node = result.nodes.first().unwrap();
	let Ast::Union(AstUnion {
		..
	}) = node
	else {
		panic!("Expected Union");
	};
}

#[test]
fn test_union_query_rejects_a_forget_duration() {
	let source = "union { from test::orders } with { forget: 1h }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);

	assert!(parser.parse().is_err(), "a forget on union must be rejected");
}

#[test]
fn test_union_query_rejects_a_full_forget_config() {
	let source = "union { from test::orders } with { forget: 30m, on: updated }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);

	assert!(parser.parse().is_err(), "a forget on union must be rejected");
}

#[test]
fn test_union_query_with_unknown_key_rejected() {
	let source = "union { from test::orders } with { unknown: 'foo' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let result = parser.parse();
	assert!(result.is_err(), "union should reject unknown WITH keys");
}
