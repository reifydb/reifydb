// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::{
	ast::ast::{Ast, expression::InfixOperator},
	token::tokenize,
};

#[test]
fn test_patch_colon_syntax() {
	let source = "PATCH {status: \"active\"}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Patch(patch)) = result.nodes.first() else {
		panic!("not patch")
	};
	assert_eq!(patch.assignments.len(), 1);

	let Ast::Infix(infix) = &patch.assignments[0] else {
		panic!("not infix")
	};
	assert!(matches!(infix.operator, InfixOperator::As(_)));
	assert_eq!(infix.right.as_identifier().text(), "status");
}

#[test]
fn test_patch_multiple_assignments() {
	let source = "PATCH {status: \"active\", score: 100}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Patch(patch)) = result.nodes.first() else {
		panic!("not patch")
	};
	assert_eq!(patch.assignments.len(), 2);

	let Ast::Infix(first_infix) = &patch.assignments[0] else {
		panic!("not infix")
	};
	assert!(matches!(first_infix.operator, InfixOperator::As(_)));
	assert_eq!(first_infix.right.as_identifier().text(), "status");

	let Ast::Infix(second_infix) = &patch.assignments[1] else {
		panic!("not infix")
	};
	assert!(matches!(second_infix.operator, InfixOperator::As(_)));
	assert_eq!(second_infix.right.as_identifier().text(), "score");
}

#[test]
fn test_patch_without_braces_fails() {
	let source = "PATCH 1";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);

	let result = parser.parse().unwrap_err();
	assert_eq!(result.code, "PATCH_001");
}
