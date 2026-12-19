// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, dml::AstAppend, query::AstFrom},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_append_query_basic() {
	let bump = Bump::new();
	let source = "append { from test::orders }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let node = result.nodes.first().unwrap();
	if let Ast::Append(AstAppend::Query {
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
		panic!("Expected Append::Query");
	}
}

#[test]
fn test_append_query_with_from() {
	let bump = Bump::new();
	let source = "from test::source1 append { from test::source2 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let statement = &result[0];
	assert_eq!(statement.nodes.len(), 2);

	assert!(matches!(statement.nodes[0], Ast::From(_)));

	if let Ast::Append(AstAppend::Query {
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
		panic!("Expected Append::Query");
	}
}

#[test]
fn test_append_query_chained() {
	let bump = Bump::new();
	let source = "from test::source1 append { from test::source2 } append { from test::source3 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let statement = &result[0];
	assert_eq!(statement.nodes.len(), 3);

	assert!(matches!(statement.nodes[0], Ast::From(_)));
	assert!(matches!(statement.nodes[1], Ast::Append(AstAppend::Query { .. })));
	assert!(matches!(statement.nodes[2], Ast::Append(AstAppend::Query { .. })));
}

#[test]
fn test_append_query_without_ttl() {
	let bump = Bump::new();
	let source = "append { from test::orders }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let node = result.nodes.first().unwrap();
	let Ast::Append(AstAppend::Query {
		..
	}) = node
	else {
		panic!("Expected Append::Query");
	};
}

#[test]
fn test_append_query_rejects_a_forget_duration() {
	let bump = Bump::new();
	let source = "append { from test::orders } with { forget: 1h }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);

	assert!(parser.parse().is_err(), "a forget on append must be rejected");
}

#[test]
fn test_append_query_rejects_a_full_forget_config() {
	let bump = Bump::new();
	let source = "append { from test::orders } with { forget: 30m, on: updated }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);

	assert!(parser.parse().is_err(), "a forget on append must be rejected");
}

#[test]
fn test_append_query_with_unknown_key_rejected() {
	let bump = Bump::new();
	let source = "append { from test::orders } with { unknown: 'foo' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();
	assert!(result.is_err(), "append should reject unknown WITH keys");
}
