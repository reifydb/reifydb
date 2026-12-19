// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::{ast::ast::Ast, token::tokenize};

#[test]
fn test_single_column() {
	let bump = Bump::new();
	let source = "SORT {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 1);
	assert_eq!(sort.directions.len(), 1);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref(), None);
}

#[test]
fn test_keyword() {
	let bump = Bump::new();
	let source = "SORT {value: ASC}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 1);
	assert_eq!(sort.directions.len(), 1);

	assert_eq!(sort.columns[0].name.text(), "value");
	assert_eq!(sort.directions[0].as_ref().unwrap().text(), "ASC");
}

#[test]
fn test_single_column_asc() {
	let bump = Bump::new();
	let source = "SORT {name: ASC}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 1);
	assert_eq!(sort.directions.len(), 1);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref().unwrap().text(), "ASC");
}

#[test]
fn test_single_column_desc() {
	let bump = Bump::new();
	let source = "SORT {name: DESC}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 1);
	assert_eq!(sort.directions.len(), 1);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref().unwrap().text(), "DESC");
}

#[test]
fn test_multiple_columns() {
	let bump = Bump::new();
	let source = "SORT {name, age}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 2);
	assert_eq!(sort.directions.len(), 2);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref(), None);

	assert_eq!(sort.columns[1].name.text(), "age");
	assert_eq!(sort.directions[1].as_ref(), None);
}

#[test]
fn test_multiple_columns_asc_desc() {
	let bump = Bump::new();
	let source = "SORT {name: ASC, age: DESC}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 2);
	assert_eq!(sort.directions.len(), 2);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref().unwrap().text(), "ASC");

	assert_eq!(sort.columns[1].name.text(), "age");
	assert_eq!(sort.directions[1].as_ref().unwrap().text(), "DESC");
}

#[test]
fn test_empty_braces() {
	let bump = Bump::new();
	let source = "SORT {}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 0);
	assert_eq!(sort.directions.len(), 0);
}

#[test]
fn test_without_braces_fails() {
	let bump = Bump::new();
	let source = "SORT name";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();

	assert!(result.is_err(), "Expected error for SORT without braces");
	let err = result.unwrap_err();
	assert_eq!(err.code, "SORT_001");
}

#[test]
fn test_space_syntax_rejected() {
	let bump = Bump::new();
	let source = "SORT {name DESC}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();

	assert!(result.is_err(), "Expected error for space-separated sort direction");
}

#[test]
fn test_colon_syntax_asc() {
	let bump = Bump::new();
	let source = "SORT {name: asc}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 1);
	assert_eq!(sort.directions.len(), 1);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref().unwrap().text(), "asc");
}

#[test]
fn test_colon_syntax_desc() {
	let bump = Bump::new();
	let source = "SORT {name: desc}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 1);
	assert_eq!(sort.directions.len(), 1);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref().unwrap().text(), "desc");
}

#[test]
fn test_colon_syntax_multiple_columns() {
	let bump = Bump::new();
	let source = "SORT {name: asc, age: desc}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 2);
	assert_eq!(sort.directions.len(), 2);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref().unwrap().text(), "asc");

	assert_eq!(sort.columns[1].name.text(), "age");
	assert_eq!(sort.directions[1].as_ref().unwrap().text(), "desc");
}

#[test]
fn test_colon_syntax_mixed() {
	let bump = Bump::new();
	let source = "SORT {name: asc, age}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Sort(sort)) = result.nodes.first() else {
		panic!("not sort")
	};
	assert_eq!(sort.columns.len(), 2);
	assert_eq!(sort.directions.len(), 2);

	assert_eq!(sort.columns[0].name.text(), "name");
	assert_eq!(sort.directions[0].as_ref().unwrap().text(), "asc");

	assert_eq!(sort.columns[1].name.text(), "age");
	assert_eq!(sort.directions[1].as_ref(), None);
}
