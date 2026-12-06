// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, column::AstType},
		parse::parse,
	},
	token::tokenize,
};

#[test]
fn test_function_no_params() {
	let bump = Bump::new();
	let source = "UDF hello () { MAP { \"message\": \"Hello\" } }";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::DefFunction(def) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected DefFunction")
	};

	assert_eq!(def.name.text(), "hello");
	assert!(def.parameters.is_empty());
	assert!(def.return_type.is_none());
}

#[test]
fn test_function_with_params() {
	let bump = Bump::new();
	let source = "UDF greet ($name) { MAP { \"message\": $name } }";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::DefFunction(def) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected DefFunction")
	};

	assert_eq!(def.name.text(), "greet");
	assert_eq!(def.parameters.len(), 1);
	assert_eq!(def.parameters[0].variable.name(), "name");
	assert!(def.parameters[0].type_annotation.is_none());
}

#[test]
fn test_function_with_typed_params() {
	let bump = Bump::new();
	let source = "UDF add ($a: int32, $b: int32) { $a + $b }";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::DefFunction(def) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected DefFunction")
	};

	assert_eq!(def.name.text(), "add");
	assert_eq!(def.parameters.len(), 2);

	assert_eq!(def.parameters[0].variable.name(), "a");
	match &def.parameters[0].type_annotation {
		Some(AstType::Unconstrained(ty)) => assert_eq!(ty.text(), "int32"),
		_ => panic!("Expected unconstrained type"),
	}

	assert_eq!(def.parameters[1].variable.name(), "b");
	match &def.parameters[1].type_annotation {
		Some(AstType::Unconstrained(ty)) => assert_eq!(ty.text(), "int32"),
		_ => panic!("Expected unconstrained type"),
	}
}

#[test]
fn test_function_with_return_type() {
	let bump = Bump::new();
	let source = "UDF add ($a: int32, $b: int32) : int32 { $a + $b }";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::DefFunction(def) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected DefFunction")
	};

	assert_eq!(def.name.text(), "add");
	match &def.return_type {
		Some(AstType::Unconstrained(ty)) => assert_eq!(ty.text(), "int32"),
		_ => panic!("Expected unconstrained return type"),
	}
}

#[test]
fn test_function_mixed_typed_params() {
	let bump = Bump::new();
	let source = "UDF example ($x, $y: int32) { $x + $y }";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::DefFunction(def) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected DefFunction")
	};

	assert_eq!(def.name.text(), "example");
	assert_eq!(def.parameters.len(), 2);

	assert_eq!(def.parameters[0].variable.name(), "x");
	assert!(def.parameters[0].type_annotation.is_none());

	assert_eq!(def.parameters[1].variable.name(), "y");
	assert!(def.parameters[1].type_annotation.is_some());
}

#[test]
fn test_return_with_value() {
	let bump = Bump::new();
	let source = "RETURN 42";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Return(ret) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected Return")
	};

	assert!(ret.value.is_some());
}

#[test]
fn test_return_without_value() {
	let bump = Bump::new();
	let source = "RETURN;";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Return(ret) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected Return")
	};

	assert!(ret.value.is_none());
}
