// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{ast::Ast, parse::parse},
	token::tokenize,
};

#[test]
fn test_namespaced_call() {
	let bump = Bump::new();
	let source = "CALL ns::greet()";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);
	let Some(Ast::Call(call)) = result[0].nodes.first() else {
		panic!("expected Call")
	};
	assert_eq!(call.function.name.text(), "greet");
	assert_eq!(call.function.namespaces.len(), 1);
	assert_eq!(call.function.namespaces[0].text(), "ns");
}

#[test]
fn test_simple_call() {
	let bump = Bump::new();
	let source = "CALL greet()";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);
	let Some(Ast::Call(call)) = result[0].nodes.first() else {
		panic!("expected Call")
	};
	assert_eq!(call.function.name.text(), "greet");
	assert!(call.function.namespaces.is_empty());
}

#[test]
fn test_simple_function_call() {
	let bump = Bump::new();
	let source = "func()";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::CallFunction(call)) = result[0].nodes.first() else {
		panic!("not call function")
	};
	assert_eq!(call.function.name.text(), "func");
	assert!(call.function.namespaces.is_empty());
	assert_eq!(call.arguments.len(), 0);
}

#[test]
fn test_function_call_with_args() {
	let bump = Bump::new();
	let source = "func('arg')";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::CallFunction(call)) = result[0].nodes.first() else {
		panic!("not call function")
	};
	assert_eq!(call.function.name.text(), "func");
	assert!(call.function.namespaces.is_empty());
	assert_eq!(call.arguments.len(), 1);
}

#[test]
fn test_namespaced_function_call() {
	let bump = Bump::new();
	let source = "blob::hex('deadbeef')";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::CallFunction(call)) = result[0].nodes.first() else {
		panic!("not call function")
	};
	assert_eq!(call.function.name.text(), "hex");
	assert_eq!(call.function.namespaces.len(), 1);
	assert_eq!(call.function.namespaces[0].text(), "blob");
	assert_eq!(call.arguments.len(), 1);
}

#[test]
fn test_deeply_nested_function_call() {
	let bump = Bump::new();
	let source = "ext::crypto::hash::sha256('data')";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::CallFunction(call)) = result[0].nodes.first() else {
		panic!("not call function")
	};
	assert_eq!(call.function.name.text(), "sha256");
	assert_eq!(call.function.namespaces.len(), 3);
	assert_eq!(call.function.namespaces[0].text(), "ext");
	assert_eq!(call.function.namespaces[1].text(), "crypto");
	assert_eq!(call.function.namespaces[2].text(), "hash");
	assert_eq!(call.arguments.len(), 1);
}

#[test]
fn test_identifier_without_parens_not_function_call() {
	let bump = Bump::new();
	let source = "identifier";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	assert!(result[0].nodes.first().unwrap().as_identifier().text() == "identifier");
}

#[test]
fn test_namespaced_function_call_with_keyword_name() {
	let bump = Bump::new();
	let source = "clock::set(1000)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::CallFunction(call)) = result[0].nodes.first() else {
		panic!("not call function")
	};
	assert_eq!(call.function.name.text(), "set");
	assert_eq!(call.function.namespaces.len(), 1);
	assert_eq!(call.function.namespaces[0].text(), "clock");
}

#[test]
fn test_namespace_access_without_parens_not_function_call() {
	let bump = Bump::new();
	let source = "namespace::identifier";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(infix)) = result[0].nodes.first() else {
		panic!("not infix")
	};
	assert_eq!(infix.left.as_identifier().text(), "namespace");
	assert_eq!(infix.right.as_identifier().text(), "identifier");
}
