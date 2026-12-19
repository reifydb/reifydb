// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::{ast::parse::Ast, token::tokenize};

#[test]
fn test_distinct_empty_braces() {
	let source = "DISTINCT {}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	if let Some(Ast::Distinct(distinct)) = result.nodes.first() {
		assert_eq!(distinct.columns.len(), 0);
	} else {
		panic!("Expected Distinct operator");
	}
}

#[test]
fn test_distinct_single_column() {
	let source = "DISTINCT {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	if let Some(Ast::Distinct(distinct)) = result.nodes.first() {
		assert_eq!(distinct.columns.len(), 1);
		assert_eq!(distinct.columns[0].name.text(), "name");
	} else {
		panic!("Expected Distinct operator");
	}
}

#[test]
fn test_distinct_multiple_columns() {
	let source = "DISTINCT {name, age}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	if let Some(Ast::Distinct(distinct)) = result.nodes.first() {
		assert_eq!(distinct.columns.len(), 2);
		assert_eq!(distinct.columns[0].name.text(), "name");
		assert_eq!(distinct.columns[1].name.text(), "age");
	} else {
		panic!("Expected Distinct operator");
	}
}

#[test]
fn test_distinct_bare_at_eof() {
	let source = "DISTINCT";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	if let Some(Ast::Distinct(distinct)) = result.nodes.first() {
		assert_eq!(distinct.columns.len(), 0);
	} else {
		panic!("Expected Distinct operator");
	}
}

#[test]
fn test_distinct_bare_followed_by_operator() {
	let source = "DISTINCT FROM users";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let result = parser.parse().unwrap();

	let statement = &result[0];
	assert!(statement.nodes.len() >= 2);
	if let Ast::Distinct(distinct) = &statement.nodes[0] {
		assert_eq!(distinct.columns.len(), 0);
	} else {
		panic!("Expected Distinct operator");
	}
}

#[test]
fn test_distinct_no_ttl_when_with_clause_absent() {
	let source = "DISTINCT { x }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Distinct(distinct)) = result.nodes.first() else {
		panic!("Expected Distinct operator");
	};
	assert!(distinct.with.is_none());
}
