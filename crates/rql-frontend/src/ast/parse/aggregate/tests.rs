// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::{
	ast::ast::{Ast, expression::InfixOperator},
	token::tokenize,
};

#[test]
fn test_single_column() {
	let bump = Bump::new();
	let source = "AGGREGATE {min(age)} BY {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 1);

	let Ast::CallFunction(projection) = &aggregate.map[0] else {
		panic!("not call function")
	};
	assert_eq!(projection.function.name.text(), "min");
	assert!(projection.function.namespaces.is_empty());

	assert_eq!(projection.arguments.len(), 1);
	let identifier = projection.arguments.nodes[0].as_identifier();
	assert_eq!(identifier.text(), "age");

	assert_eq!(aggregate.by.len(), 1);
	assert!(matches!(aggregate.by[0], Ast::Identifier(_)));
	assert_eq!(aggregate.by[0].as_identifier().text(), "name");
}

#[test]
fn test_keyword() {
	let bump = Bump::new();
	let source = "AGGREGATE {min(value)} BY {value}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 1);

	let Ast::CallFunction(projection) = &aggregate.map[0] else {
		panic!("not call function")
	};
	assert_eq!(projection.function.name.text(), "min");
	assert!(projection.function.namespaces.is_empty());

	assert_eq!(projection.arguments.len(), 1);
	let identifier = projection.arguments.nodes[0].as_identifier();
	assert_eq!(identifier.text(), "value");

	assert_eq!(aggregate.by.len(), 1);
	assert!(matches!(aggregate.by[0], Ast::Identifier(_)));
	assert_eq!(aggregate.by[0].as_identifier().text(), "value");
}

#[test]
fn test_alias_colon() {
	let bump = Bump::new();
	let source = "AGGREGATE { min_age: min(age) } BY {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 1);

	let Ast::Infix(projection) = &aggregate.map[0] else {
		panic!("not infix")
	};

	let Ast::CallFunction(call_min) = &*projection.left else {
		panic!("not call function")
	};
	assert_eq!(call_min.function.name.text(), "min");
	assert!(call_min.function.namespaces.is_empty());

	assert_eq!(call_min.arguments.len(), 1);
	let identifier = call_min.arguments.nodes[0].as_identifier();
	assert_eq!(identifier.text(), "age");

	assert!(matches!(projection.operator, InfixOperator::As(_)));
	let identifier = projection.right.as_identifier();
	assert_eq!(identifier.text(), "min_age");

	assert_eq!(aggregate.by.len(), 1);
	assert!(matches!(aggregate.by[0], Ast::Identifier(_)));
	assert_eq!(aggregate.by[0].as_identifier().text(), "name");
}

#[test]
fn test_no_projection_single_column() {
	let bump = Bump::new();
	let source = "AGGREGATE BY {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 0);

	assert_eq!(aggregate.by.len(), 1);
	assert!(matches!(aggregate.by[0], Ast::Identifier(_)));
	assert_eq!(aggregate.by[0].as_identifier().text(), "name");
}

#[test]
fn test_no_projection_multiple_columns() {
	let bump = Bump::new();
	let source = "AGGREGATE BY {name, age}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 0);
	assert_eq!(aggregate.by.len(), 2);

	assert!(matches!(aggregate.by[0], Ast::Identifier(_)));
	assert_eq!(aggregate.by[0].as_identifier().text(), "name");

	assert!(matches!(aggregate.by[1], Ast::Identifier(_)));
	assert_eq!(aggregate.by[1].as_identifier().text(), "age");
}

#[test]
fn test_many() {
	let bump = Bump::new();
	let source = "AGGREGATE {min(age), max(age)} BY {name, gender}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 2);

	let Ast::CallFunction(projection) = &aggregate.map[0] else {
		panic!("not call function")
	};
	assert_eq!(projection.function.name.text(), "min");
	assert!(projection.function.namespaces.is_empty());

	assert_eq!(projection.arguments.len(), 1);
	let identifier = projection.arguments.nodes[0].as_identifier();
	assert_eq!(identifier.text(), "age");

	let Ast::CallFunction(projection) = &aggregate.map[1] else {
		panic!("not call function")
	};
	assert_eq!(projection.function.name.text(), "max");
	assert!(projection.function.namespaces.is_empty());

	assert_eq!(projection.arguments.len(), 1);
	let identifier = projection.arguments.nodes[0].as_identifier();
	assert_eq!(identifier.text(), "age");

	assert_eq!(aggregate.by.len(), 2);
	assert!(matches!(aggregate.by[0], Ast::Identifier(_)));
	assert_eq!(aggregate.by[0].as_identifier().text(), "name");

	assert!(matches!(aggregate.by[1], Ast::Identifier(_)));
	assert_eq!(aggregate.by[1].as_identifier().text(), "gender");
}

#[test]
fn test_single_projection_with_braces() {
	let bump = Bump::new();
	let source = "AGGREGATE {min(age)} BY {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 1);

	let Ast::CallFunction(projection) = &aggregate.map[0] else {
		panic!("not call function")
	};
	assert_eq!(projection.function.name.text(), "min");
	assert!(projection.function.namespaces.is_empty());

	assert_eq!(projection.arguments.len(), 1);
	let identifier = projection.arguments.nodes[0].as_identifier();
	assert_eq!(identifier.text(), "age");

	assert_eq!(aggregate.by.len(), 1);
	assert_eq!(aggregate.by[0].as_identifier().text(), "name");
}

#[test]
fn test_single_by_with_braces() {
	let bump = Bump::new();
	let source = "AGGREGATE BY {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 0);
	assert_eq!(aggregate.by.len(), 1);
	assert_eq!(aggregate.by[0].as_identifier().text(), "name");
}

#[test]
fn an_aggregate_without_a_with_clause_declares_no_ttl() {
	let bump = Bump::new();
	let source = "AGGREGATE { count(value) } BY { slot }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	assert!(matches!(result.nodes.first(), Some(Ast::Aggregate(aggregate)) if aggregate.with.is_none()));
}

#[test]
fn test_maps_without_braces_fails() {
	let bump = Bump::new();
	let source = "AGGREGATE min(age) BY {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap_err();
	assert_eq!(result.code, "AGGREGATE_004")
}

#[test]
fn test_by_without_braces_fails() {
	let bump = Bump::new();
	let source = "AGGREGATE { count(value) } BY name";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap_err();
	assert_eq!(result.code, "AGGREGATE_005")
}

#[test]
fn test_empty_by_clause() {
	let bump = Bump::new();
	let source = "AGGREGATE { count(value) } BY {}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 1);

	let Ast::CallFunction(projection) = &aggregate.map[0] else {
		panic!("not call function")
	};
	assert_eq!(projection.function.name.text(), "count");
	assert!(projection.function.namespaces.is_empty());

	assert_eq!(projection.arguments.len(), 1);
	let identifier = projection.arguments.nodes[0].as_identifier();
	assert_eq!(identifier.text(), "value");

	assert_eq!(aggregate.by.len(), 0);
}

#[test]
fn test_global_aggregate() {
	let bump = Bump::new();
	let source = "AGGREGATE { count(value) } ";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();

	let result = result.pop().unwrap();
	let Some(Ast::Aggregate(aggregate)) = result.nodes.first() else {
		panic!("not aggregate")
	};
	assert_eq!(aggregate.map.len(), 1);

	let Ast::CallFunction(projection) = &aggregate.map[0] else {
		panic!("not call function")
	};
	assert_eq!(projection.function.name.text(), "count");
	assert!(projection.function.namespaces.is_empty());

	assert_eq!(projection.arguments.len(), 1);
	let identifier = projection.arguments.nodes[0].as_identifier();
	assert_eq!(identifier.text(), "value");

	assert_eq!(aggregate.by.len(), 0);
}
