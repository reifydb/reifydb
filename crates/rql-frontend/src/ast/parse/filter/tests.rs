// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, expression::InfixOperator, query::AstLiteral},
		parse::Parser,
	},
	token::{keyword::Keyword, token::TokenKind, tokenize},
};

#[test]
fn test_simple_comparison() {
	let bump = Bump::new();
	let source = "filter {price > 100}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	assert_eq!(filter.token.kind, TokenKind::Keyword(Keyword::Filter));

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert_eq!(node.left.as_identifier().text(), "price");
	assert!(matches!(node.operator, InfixOperator::GreaterThan(_)));
	let Ast::Literal(AstLiteral::Number(right_number)) = &*node.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "100");
}

#[test]
fn test_nested_expression() {
	let bump = Bump::new();
	let source = "filter {(price + fee) > 100}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(node.operator, InfixOperator::GreaterThan(_)));
	let Ast::Literal(AstLiteral::Number(right_number)) = &*node.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "100");

	let Ast::Tuple(left_tuple) = &*node.left else {
		panic!("not tuple")
	};
	let Ast::Infix(nested) = &left_tuple.nodes[0] else {
		panic!("not infix")
	};
	assert_eq!(nested.left.as_identifier().text(), "price");
	assert!(matches!(nested.operator, InfixOperator::Add(_)));
	assert_eq!(nested.right.as_identifier().text(), "fee");
}

#[test]
fn test_filter_without_braces() {
	let bump = Bump::new();
	let source = "filter price > 100";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert_eq!(node.left.as_identifier().text(), "price");
	assert!(matches!(node.operator, InfixOperator::GreaterThan(_)));
	let Ast::Literal(AstLiteral::Number(right_number)) = &*node.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "100");
}

#[test]
fn test_keyword() {
	let bump = Bump::new();
	let source = "filter {value > 100}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert_eq!(node.left.as_identifier().text(), "value");
	assert!(matches!(node.operator, InfixOperator::GreaterThan(_)));
	let Ast::Literal(AstLiteral::Number(right_number)) = &*node.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "100");
}

#[test]
fn test_logical_and() {
	let bump = Bump::new();
	let source = "filter {price > 100 and qty < 50}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(node.operator, InfixOperator::And(_)));

	let Ast::Infix(left) = &*node.left else {
		panic!("not infix")
	};
	assert_eq!(left.left.as_identifier().text(), "price");
	assert!(matches!(left.operator, InfixOperator::GreaterThan(_)));
	let Ast::Literal(AstLiteral::Number(right_number)) = &*left.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "100");

	let Ast::Infix(right) = &*node.right else {
		panic!("not infix")
	};
	assert_eq!(right.left.as_identifier().text(), "qty");
	assert!(matches!(right.operator, InfixOperator::LessThan(_)));
	let Ast::Literal(AstLiteral::Number(right_number)) = &*right.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "50");
}

#[test]
fn test_logical_or() {
	let bump = Bump::new();
	let source = "filter {active == true or premium == true}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(node.operator, InfixOperator::Or(_)));

	let Ast::Infix(left) = &*node.left else {
		panic!("not infix")
	};
	assert_eq!(left.left.as_identifier().text(), "active");
	assert!(matches!(left.operator, InfixOperator::Equal(_)));

	let Ast::Infix(right) = &*node.right else {
		panic!("not infix")
	};
	assert_eq!(right.left.as_identifier().text(), "premium");
	assert!(matches!(right.operator, InfixOperator::Equal(_)));
}

#[test]
fn test_logical_xor() {
	let bump = Bump::new();
	let source = "filter {active == true xor guest == true}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(node.operator, InfixOperator::Xor(_)));

	let Ast::Infix(left) = &*node.left else {
		panic!("not infix")
	};
	assert_eq!(left.left.as_identifier().text(), "active");
	assert!(matches!(left.operator, InfixOperator::Equal(_)));

	let Ast::Infix(right) = &*node.right else {
		panic!("not infix")
	};
	assert_eq!(right.left.as_identifier().text(), "guest");
	assert!(matches!(right.operator, InfixOperator::Equal(_)));
}

#[test]
fn test_comptokenize_logical_chain() {
	let bump = Bump::new();
	let source = "filter {active == true and price > 100 or premium == true}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(node.operator, InfixOperator::Or(_)));

	let Ast::Infix(left_and) = &*node.left else {
		panic!("not infix")
	};
	assert!(matches!(left_and.operator, InfixOperator::And(_)));

	let Ast::Infix(right_or) = &*node.right else {
		panic!("not infix")
	};
	assert_eq!(right_or.left.as_identifier().text(), "premium");
	assert!(matches!(right_or.operator, InfixOperator::Equal(_)));
}

#[test]
fn test_filter_with_braces() {
	let bump = Bump::new();
	let source = "filter { price > 100 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	assert_eq!(filter.token.kind, TokenKind::Keyword(Keyword::Filter));

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert_eq!(node.left.as_identifier().text(), "price");
	assert!(matches!(node.operator, InfixOperator::GreaterThan(_)));
	let Ast::Literal(AstLiteral::Number(right_number)) = &*node.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "100");
}

#[test]
fn test_filter_comptokenize_expression_with_braces() {
	let bump = Bump::new();
	let source = "filter { (price + fee) > 100 and active == true }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(node.operator, InfixOperator::And(_)));

	let Ast::Infix(left) = &*node.left else {
		panic!("not infix")
	};
	assert!(matches!(left.operator, InfixOperator::GreaterThan(_)));
	let Ast::Literal(AstLiteral::Number(right_number)) = &*left.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "100");

	let Ast::Tuple(left_tuple) = &*left.left else {
		panic!("not tuple")
	};
	let Ast::Infix(nested) = &left_tuple.nodes[0] else {
		panic!("not infix")
	};
	assert_eq!(nested.left.as_identifier().text(), "price");
	assert!(matches!(nested.operator, InfixOperator::Add(_)));
	assert_eq!(nested.right.as_identifier().text(), "fee");

	let Ast::Infix(right) = &*node.right else {
		panic!("not infix")
	};
	assert_eq!(right.left.as_identifier().text(), "active");
	assert!(matches!(right.operator, InfixOperator::Equal(_)));
}

#[test]
fn test_filter_without_braces_logical() {
	let bump = Bump::new();
	let source = "filter active == true and price > 100";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(node.operator, InfixOperator::And(_)));

	let Ast::Infix(left) = &*node.left else {
		panic!("not infix")
	};
	assert_eq!(left.left.as_identifier().text(), "active");

	let Ast::Infix(right) = &*node.right else {
		panic!("not infix")
	};
	assert_eq!(right.left.as_identifier().text(), "price");
}

#[test]
fn test_filter_with_braces_logical_operators() {
	let bump = Bump::new();
	let source = "filter { active == true or premium == true }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let filter = parser.parse_filter().unwrap();

	let Ast::Infix(node) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(node.operator, InfixOperator::Or(_)));

	let Ast::Infix(left) = &*node.left else {
		panic!("not infix")
	};
	assert_eq!(left.left.as_identifier().text(), "active");
	assert!(matches!(left.operator, InfixOperator::Equal(_)));

	let Ast::Infix(right) = &*node.right else {
		panic!("not infix")
	};
	assert_eq!(right.left.as_identifier().text(), "premium");
	assert!(matches!(right.operator, InfixOperator::Equal(_)));
}

#[test]
fn test_filter_empty_braces() {
	let bump = Bump::new();
	let source = "filter { }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_filter().unwrap();
	assert!(matches!(&*result.node, Ast::Nop));
}
