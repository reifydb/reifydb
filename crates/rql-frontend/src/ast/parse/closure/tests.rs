// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, control::LetValue},
		parse::parse,
	},
	bump::BumpBox,
	token::tokenize,
};

#[test]
fn test_closure_simple() {
	let bump = Bump::new();
	let source = "let $double = ($x) { $x * 2 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Let(let_node) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected Let")
	};

	if let LetValue::Expression(expr) = let_node.value {
		assert!(matches!(*expr, Ast::Closure(_)));
	} else {
		panic!("Expected expression value");
	}
}

#[test]
fn test_closure_multi_param() {
	let bump = Bump::new();
	let source = "let $add = ($a, $b) { $a + $b }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Let(let_node) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected Let")
	};

	if let LetValue::Expression(expr) = let_node.value {
		let inner = BumpBox::into_inner(expr);
		if let Ast::Closure(closure) = inner {
			assert_eq!(closure.parameters.len(), 2);
			assert_eq!(closure.parameters[0].variable.name(), "a");
			assert_eq!(closure.parameters[1].variable.name(), "b");
		} else {
			panic!("Expected Closure");
		}
	} else {
		panic!("Expected expression value");
	}
}

#[test]
fn test_closure_empty_params() {
	let bump = Bump::new();
	let source = "let $greet = () { 42 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Ast::Let(let_node) = result.pop().unwrap().nodes.pop().unwrap() else {
		panic!("Expected Let")
	};

	if let LetValue::Expression(expr) = let_node.value {
		let inner = BumpBox::into_inner(expr);
		if let Ast::Closure(closure) = inner {
			assert_eq!(closure.parameters.len(), 0);
		} else {
			panic!("Expected Closure");
		}
	} else {
		panic!("Expected expression value");
	}
}
