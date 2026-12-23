// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Deref, sync::Arc};

use crate::{
	ast::{
		ast::{
			Ast,
			expression::{AstLiteralNumber, AstPrefix, AstPrefixOperator, InfixOperator},
			query::AstLiteral,
		},
		parse::parse,
	},
	token::tokenize,
};

#[test]
fn test_negative_number() {
	let source = "-2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Literal(AstLiteral::Number(AstLiteralNumber {
		fragment: token,
		..
	}))) = result[0].nodes.first()
	else {
		panic!()
	};
	assert_eq!(token.text(), "-2");
}

#[test]
fn test_group_plus() {
	let source = "+(2)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Prefix(AstPrefix {
		operator,
		node,
	})) = result[0].nodes.first()
	else {
		panic!()
	};
	assert!(matches!(*operator, AstPrefixOperator::Plus(_)));

	let Ast::Tuple(tuple) = node.deref() else {
		panic!()
	};
	let Ast::Literal(AstLiteral::Number(node)) = &tuple.nodes.first().unwrap() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_group_negate() {
	let source = "-(2)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Prefix(AstPrefix {
		operator,
		node,
	})) = result[0].nodes.first()
	else {
		panic!()
	};
	assert!(matches!(*operator, AstPrefixOperator::Negate(_)));

	let Ast::Tuple(tuple) = node.deref() else {
		panic!()
	};
	let Ast::Literal(AstLiteral::Number(node)) = &tuple.nodes.first().unwrap() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_group_negate_negative_number() {
	let source = "-(-2)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Prefix(AstPrefix {
		operator,
		node,
	})) = result[0].nodes.first()
	else {
		panic!()
	};
	assert!(matches!(*operator, AstPrefixOperator::Negate(_)));

	let Ast::Tuple(tuple) = node.deref() else {
		panic!()
	};
	let Ast::Literal(AstLiteral::Number(AstLiteralNumber {
		fragment: token,
		..
	})) = &tuple.nodes.first().unwrap()
	else {
		panic!()
	};
	assert_eq!(token.text(), "-2");
}

#[test]
fn test_not_false() {
	let source = "!false";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Prefix(AstPrefix {
		operator,
		node,
	})) = result[0].nodes.first()
	else {
		panic!()
	};
	assert!(matches!(*operator, AstPrefixOperator::Not(_)));

	let Ast::Literal(AstLiteral::Bool(node)) = node.deref() else {
		panic!()
	};
	assert!(!node.value());
}

#[test]
fn test_not_word_false() {
	let source = "not false";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Prefix(AstPrefix {
		operator,
		node,
	})) = result[0].nodes.first()
	else {
		panic!()
	};
	assert!(matches!(*operator, AstPrefixOperator::Not(_)));

	let Ast::Literal(AstLiteral::Bool(node)) = node.deref() else {
		panic!()
	};
	assert!(!node.value());
}

#[test]
fn test_not_comparison_precedence() {
	let source = "not x == 5";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Prefix(AstPrefix {
		operator,
		node,
	})) = result[0].nodes.first()
	else {
		panic!("Expected prefix expression, got {:?}", result[0].nodes.first())
	};
	assert!(matches!(*operator, AstPrefixOperator::Not(_)));

	let Ast::Infix(inner) = node.deref() else {
		panic!("Expected infix comparison inside NOT, got {:?}", node.deref())
	};

	assert!(matches!(inner.operator, InfixOperator::Equal(_)));

	let Ast::Identifier(left_id) = inner.left.deref() else {
		panic!("Expected identifier on left side")
	};
	assert_eq!(left_id.text(), "x");

	let Ast::Literal(AstLiteral::Number(right_num)) = inner.right.deref() else {
		panic!("Expected number on right side")
	};
	assert_eq!(right_num.value(), "5");
}
