// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{
			Ast, AstCast,
			column::AstType,
			query::{AstDescribe, AstLiteral},
		},
		parse::parse,
	},
	token::tokenize,
};

#[test]
fn describe_query() {
	let bump = Bump::new();
	let source = "describe { map {cast(9924, int64)} }";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Describe(describe)) = result.first().unwrap().nodes.first() else {
		panic!("not describe")
	};
	match describe {
		AstDescribe::Query {
			node,
			..
		} => {
			let Ast::Map(map) = &**node else {
				panic!("not map")
			};
			assert_eq!(map.nodes.len(), 1);

			let Ast::Cast(AstCast {
				expression,
				ty,
				..
			}) = &map.nodes[0]
			else {
				panic!("not cast")
			};
			let Ast::Literal(AstLiteral::Number(expression_number)) = &**expression else {
				panic!("not number")
			};
			assert_eq!(expression_number.value(), "9924");
			assert!(matches!(ty, AstType::Unconstrained(name) if name.text() == "int64"));
		}
	};
}
