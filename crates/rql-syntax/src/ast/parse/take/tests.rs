// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::tokenize;

#[test]
fn test_take_with_braces() {
	let source = "TAKE {10}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Take(take)) = result.nodes.first() else {
		panic!("not take")
	};
	assert_eq!(take.take, AstTakeValue::Literal(10));
}

#[test]
fn test_take_without_braces() {
	let source = "TAKE 10";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Take(take)) = result.nodes.first() else {
		panic!("not take")
	};
	assert_eq!(take.take, AstTakeValue::Literal(10));
}

#[test]
fn test_take_zero() {
	let source = "TAKE 0";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Take(take)) = result.nodes.first() else {
		panic!("not take")
	};
	assert_eq!(take.take, AstTakeValue::Literal(0));
}

#[test]
fn test_take_negative() {
	let source = "TAKE -1";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let result = parser.parse();

	let error = result.unwrap_err();
	assert_eq!(error.code.as_str(), "TAKE_001");
}
