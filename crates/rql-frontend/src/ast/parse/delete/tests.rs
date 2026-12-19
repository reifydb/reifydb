// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, expression::InfixOperator, query::AstTakeValue},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_basic_delete_syntax() {
	let bump = Bump::new();
	let source = r#"
        DELETE users FILTER {id == 1}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Delete(delete)) = result.nodes.first() else {
		panic!("not delete")
	};

	assert!(delete.target.namespace.is_empty());
	assert_eq!(delete.target.name.text(), "users");

	assert!(matches!(*delete.filter, Ast::Filter(_)));
}

#[test]
fn test_delete_with_namespace() {
	let bump = Bump::new();
	let source = r#"
        DELETE test::users FILTER {id == 1}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Delete(delete)) = result.nodes.first() else {
		panic!("not delete")
	};

	assert_eq!(delete.target.namespace[0].text(), "test");
	assert_eq!(delete.target.name.text(), "users");
}

#[test]
fn test_delete_complex_filter() {
	let bump = Bump::new();
	let source = r#"
        DELETE users FILTER {age > 18 and active == false}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Delete(delete)) = result.nodes.first() else {
		panic!("not delete")
	};

	let Ast::Filter(filter) = &*delete.filter else {
		panic!("not filter")
	};
	let Ast::Infix(condition) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(condition.operator, InfixOperator::And(_)));
}

#[test]
fn test_delete_with_take() {
	let bump = Bump::new();
	let source = r#"
        DELETE users FILTER {id > 0} TAKE 5
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Delete(delete)) = result.nodes.first() else {
		panic!("not delete")
	};

	let Some(Ast::Take(take)) = delete.take.as_deref() else {
		panic!("not take")
	};
	assert_eq!(take.take, AstTakeValue::Literal(5));
}

#[test]
fn test_delete_with_take_and_returning() {
	let bump = Bump::new();
	let source = r#"
        DELETE users FILTER {id > 0} TAKE 5 RETURNING { id }
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Delete(delete)) = result.nodes.first() else {
		panic!("not delete")
	};

	let Some(Ast::Take(take)) = delete.take.as_deref() else {
		panic!("not take")
	};
	assert_eq!(take.take, AstTakeValue::Literal(5));
	assert!(delete.returning.is_some());
}

#[test]
fn test_delete_without_take() {
	let bump = Bump::new();
	let source = r#"
        DELETE users FILTER {id > 0}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Delete(delete)) = result.nodes.first() else {
		panic!("not delete")
	};

	assert!(delete.take.is_none());
}

#[test]
fn test_delete_missing_filter_fails() {
	let bump = Bump::new();
	let source = r#"
        DELETE users
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();
	assert!(result.is_err());
}

#[test]
fn test_delete_missing_target_fails() {
	let bump = Bump::new();
	let source = r#"
        DELETE FILTER id == 1
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();
	assert!(result.is_err());
}
