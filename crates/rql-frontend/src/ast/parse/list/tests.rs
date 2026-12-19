// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, query::AstLiteral},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_empty() {
	let bump = Bump::new();
	let source = "[]";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::List(list)) = result.nodes.first() else {
		panic!("not list")
	};
	assert_eq!(list.len(), 0);
}

#[test]
fn test_single() {
	let bump = Bump::new();
	let source = "[ 'ReifyDB' ]";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::List(list)) = result.nodes.first() else {
		panic!("not list")
	};
	assert_eq!(list.len(), 1);

	let Ast::Literal(AstLiteral::Text(literal)) = &list[0] else {
		panic!("not text")
	};
	assert_eq!(literal.value(), "ReifyDB");
}

#[test]
fn test_numbers() {
	let bump = Bump::new();
	let source = "[1, 2.2 , 2.34142]";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::List(list)) = result.nodes.first() else {
		panic!("not list")
	};
	assert_eq!(list.len(), 3);

	let Ast::Literal(AstLiteral::Number(first)) = &list[0] else {
		panic!("not number")
	};
	assert_eq!(first.value(), "1");

	let Ast::Literal(AstLiteral::Number(second)) = &list[1] else {
		panic!("not number")
	};
	assert_eq!(second.value(), "2.2");

	let Ast::Literal(AstLiteral::Number(third)) = &list[2] else {
		panic!("not number")
	};
	assert_eq!(third.value(), "2.34142");
}

#[test]
fn test_row() {
	let bump = Bump::new();
	let source = "[ { field: 'value' }]";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::List(list)) = result.nodes.first() else {
		panic!("not list")
	};
	assert_eq!(list.len(), 1);

	let Ast::Inline(row) = &list[0] else {
		panic!("not inline")
	};
	assert_eq!(row.keyed_values.len(), 1);

	assert_eq!(row.keyed_values[0].key.text(), "field");
	let Ast::Literal(AstLiteral::Text(value_text)) = &*row.keyed_values[0].value else {
		panic!("not text")
	};
	assert_eq!(value_text.value(), "value");
}
