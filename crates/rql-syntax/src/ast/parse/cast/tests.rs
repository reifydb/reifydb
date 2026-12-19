// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::{
	ast::{
		ast::{Ast, AstCast, column::AstType, query::AstLiteral},
		parse::parse,
	},
	token::tokenize,
};

#[test]
fn test_cast() {
	let source = "cast(9924, int64)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let result = parse(tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Cast(AstCast {
		expression,
		ty,
		..
	})) = result[0].nodes.first()
	else {
		panic!("not cast")
	};
	let Ast::Literal(AstLiteral::Number(expression_number)) = &**expression else {
		panic!("not number")
	};
	assert_eq!(expression_number.value(), "9924");
	assert!(matches!(ty, AstType::Named(name) if name.text() == "int64"));
}
