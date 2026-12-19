// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::token::tokenize;

#[test]
fn test_take_with_braces() {
	let bump = Bump::new();
	let source = "TAKE {10}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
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
	let bump = Bump::new();
	let source = "TAKE 10";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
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
	let bump = Bump::new();
	let source = "TAKE 0";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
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
	let bump = Bump::new();
	let source = "TAKE -1";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();

	let error = result.unwrap_err();
	assert_eq!(error.code.as_str(), "TAKE_001");
}
