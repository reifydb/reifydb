// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::{
	ast::{
		ast::{
			Ast,
			alter::{AstAlter, AstAlterSequence},
			query::AstLiteral,
		},
		parse::Parser,
	},
	bump::Bump,
	token::tokenize,
};

#[test]
fn test_alter_sequence_with_shape() {
	let bump = Bump::new();
	let source = "ALTER SEQUENCE test::users::id SET VALUE 1000";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Alter(alter)) = result.nodes.first() else {
		panic!("not alter")
	};
	let alter = &**alter;

	match alter {
		AstAlter::Sequence(AstAlterSequence {
			sequence,
			column,
			value,
			..
		}) => {
			assert!(!sequence.namespace.is_empty());
			assert_eq!(sequence.namespace[0].text(), "test");
			assert_eq!(sequence.name.text(), "users");
			assert_eq!(column.text(), "id");
			match value {
				AstLiteral::Number(num) => {
					assert_eq!(num.value(), "1000")
				}
				_ => panic!("Expected number literal"),
			}
		}
		_ => panic!("Expected AstAlter::Sequence"),
	}
}

#[test]
fn test_alter_sequence_without_shape() {
	let bump = Bump::new();
	let source = "ALTER SEQUENCE users::id SET VALUE 500";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Alter(alter)) = result.nodes.first() else {
		panic!("not alter")
	};
	let alter = &**alter;

	match alter {
		AstAlter::Sequence(AstAlterSequence {
			sequence,
			column,
			value,
			..
		}) => {
			assert!(sequence.namespace.is_empty());
			assert_eq!(sequence.name.text(), "users");
			assert_eq!(column.text(), "id");
			match value {
				AstLiteral::Number(num) => {
					assert_eq!(num.value(), "500")
				}
				_ => panic!("Expected number literal"),
			}
		}
		_ => panic!("Expected AstAlter::Sequence"),
	}
}
