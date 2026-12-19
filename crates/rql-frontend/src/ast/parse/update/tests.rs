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
fn test_basic_update_syntax() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users { name: 'alice' } FILTER {id == 1}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Update(update)) = result.nodes.first() else {
		panic!("not update")
	};

	assert!(update.target.namespace.is_empty());
	assert_eq!(update.target.name.text(), "users");

	assert_eq!(update.assignments.len(), 1);
	let Ast::Infix(assignment) = &update.assignments[0] else {
		panic!("not infix")
	};
	assert!(matches!(assignment.operator, InfixOperator::As(_)));

	assert!(matches!(*update.filter, Ast::Filter(_)));
}

#[test]
fn test_update_with_namespace() {
	let bump = Bump::new();
	let source = r#"
        UPDATE test::users { name: 'alice' } FILTER {id == 1}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Update(update)) = result.nodes.first() else {
		panic!("not update")
	};

	assert_eq!(update.target.namespace[0].text(), "test");
	assert_eq!(update.target.name.text(), "users");
}

#[test]
fn test_update_multiple_assignments() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users { name: 'alice', age: 30, active: true } FILTER {id == 1}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Update(update)) = result.nodes.first() else {
		panic!("not update")
	};

	assert_eq!(update.assignments.len(), 3);
}

#[test]
fn test_update_complex_filter() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users { status: 'inactive' } FILTER {age > 18 and active == true}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Update(update)) = result.nodes.first() else {
		panic!("not update")
	};

	let Ast::Filter(filter) = &*update.filter else {
		panic!("not filter")
	};
	let Ast::Infix(condition) = &*filter.node else {
		panic!("not infix")
	};
	assert!(matches!(condition.operator, InfixOperator::And(_)));
}

#[test]
fn test_update_with_take() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users { x: 1 } FILTER {id > 0} TAKE 10
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Update(update)) = result.nodes.first() else {
		panic!("not update")
	};

	let Some(Ast::Take(take)) = update.take.as_deref() else {
		panic!("not take")
	};
	assert_eq!(take.take, AstTakeValue::Literal(10));
}

#[test]
fn test_update_with_take_variable() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users { x: 1 } FILTER {id > 0} TAKE $limit
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Update(update)) = result.nodes.first() else {
		panic!("not update")
	};

	let Some(Ast::Take(take)) = update.take.as_deref() else {
		panic!("not take")
	};
	assert!(matches!(take.take, AstTakeValue::Variable(_)));
}

#[test]
fn test_update_without_take() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users { x: 1 } FILTER {id > 0}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Update(update)) = result.nodes.first() else {
		panic!("not update")
	};

	assert!(update.take.is_none());
}

#[test]
fn test_update_missing_filter_fails() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users { name: 'alice' }
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();
	assert!(result.is_err());
}

#[test]
fn test_update_missing_assignments_fails() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users FILTER id == 1
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();
	assert!(result.is_err());
}

#[test]
fn test_update_empty_assignments_fails() {
	let bump = Bump::new();
	let source = r#"
        UPDATE users { } FILTER id == 1
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse();
	assert!(result.is_err());
}

#[test]
fn test_update_with_as_alias_is_refused_at_as() {
	let bump = Bump::new();
	let source = "UPDATE test::t { 5 as v } FILTER { id == 1 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let error = parser.parse().unwrap_err();
	assert_eq!(error.code, "AST_005");
	assert_eq!(error.fragment.text(), "as");
	assert_eq!((error.fragment.line().0, error.fragment.column().0), (1, 20));
}
