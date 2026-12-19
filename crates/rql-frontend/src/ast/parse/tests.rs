// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{
			Ast,
			query::{AstFrom, AstLiteral},
		},
		parse::{Parser, Precedence, parse},
	},
	diagnostic::AstError,
	token::{
		operator::Operator,
		separator::Separator,
		token::{Literal, TokenKind},
		tokenize,
	},
};

#[test]
fn test_advance_but_eof() {
	let bump = Bump::new();
	let mut parser = Parser::new(&bump, "", vec![]);
	let result = parser.advance();
	assert_eq!(result, Err(AstError::UnexpectedEof.into()))
}

#[test]
fn test_advance() {
	let bump = Bump::new();
	let source = "1 + 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);

	let one = parser.advance().unwrap();
	assert_eq!(one.kind, TokenKind::Literal(Literal::Number));
	assert_eq!(one.fragment.text(), "1");

	let plus = parser.advance().unwrap();
	assert_eq!(plus.kind, TokenKind::Operator(Operator::Plus));
	assert_eq!(plus.fragment.text(), "+");

	let two = parser.advance().unwrap();
	assert_eq!(two.kind, TokenKind::Literal(Literal::Number));
	assert_eq!(two.fragment.text(), "2");
}

#[test]
fn test_consume_but_eof() {
	let bump = Bump::new();
	let source = "";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let err = parser.consume(TokenKind::Identifier).err().unwrap();
	assert_eq!(err, AstError::UnexpectedEof.into())
}

#[test]
fn test_consume_but_unexpected_token() {
	let bump = Bump::new();
	let source = "false";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.consume(TokenKind::Literal(Literal::True));
	assert!(result.is_err());

	assert!(result.is_err());
}

#[test]
fn test_consume() {
	let bump = Bump::new();
	let source = "true 99";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.consume(TokenKind::Literal(Literal::True)).unwrap();
	assert_eq!(result.kind, TokenKind::Literal(Literal::True));

	let result = parser.consume(TokenKind::Literal(Literal::Number)).unwrap();
	assert_eq!(result.kind, TokenKind::Literal(Literal::Number));
}

#[test]
fn test_consume_if_but_eof() {
	let bump = Bump::new();
	let source = "";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.consume_if(TokenKind::Literal(Literal::True));
	assert_eq!(result, Ok(None))
}

#[test]
fn test_consume_if_but_unexpected_token() {
	let bump = Bump::new();
	let source = "false";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.consume_if(TokenKind::Literal(Literal::True));
	assert_eq!(result, Ok(None));
}

#[test]
fn test_consume_if() {
	let bump = Bump::new();
	let source = "true 0x99";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.consume_if(TokenKind::Literal(Literal::True)).unwrap().unwrap();
	assert_eq!(result.kind, TokenKind::Literal(Literal::True));

	let result = parser.consume_if(TokenKind::Literal(Literal::Number)).unwrap().unwrap();
	assert_eq!(result.kind, TokenKind::Literal(Literal::Number));
}

#[test]
fn test_current_but_eof() {
	let bump = Bump::new();
	let source = "";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let parser = Parser::new(&bump, source, tokens);
	let result = parser.current();
	assert_eq!(result, Err(AstError::UnexpectedEof.into()))
}

#[test]
fn test_semicolon_statement_separation() {
	let bump = Bump::new();
	let source = "let $x = 1; FROM users";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let statements = parser.parse().unwrap();
	assert_eq!(statements.len(), 2, "Should parse two separate statements");

	let first_stmt = &statements[0];
	assert_eq!(first_stmt.nodes.len(), 1);
	assert!(matches!(first_stmt.nodes[0], Ast::Let(_)));

	let second_stmt = &statements[1];
	assert_eq!(second_stmt.nodes.len(), 1);
	assert!(matches!(second_stmt.nodes[0], Ast::From(_)));
}

#[test]
fn test_variable_multiline_separation() {
	let bump = Bump::new();
	let rql = r#"
	let $user_data = FROM [{ name: "Alice", age: 25 }, { name: "Bob", age: 17 }, { name: "Carol", age: 30 }] | FILTER {age > 21};
	FROM $user_data
	"#;
	let shared_source: Arc<str> = Arc::from(rql);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, rql, tokens);
	let statements = parser.parse().unwrap();
	assert_eq!(statements.len(), 2, "Should parse two separate statements from multiline input");

	let first_stmt = &statements[0];
	assert_eq!(first_stmt.nodes.len(), 1);
	assert!(matches!(first_stmt.nodes[0], Ast::Let(_)));

	let second_stmt = &statements[1];
	assert_eq!(second_stmt.nodes.len(), 1);
	if let Ast::From(from_ast) = &second_stmt.nodes[0] {
		assert!(matches!(from_ast, AstFrom::Variable { .. }));
	} else {
		panic!("Expected FROM statement with variable");
	}
}

#[test]
fn test_current() {
	let bump = Bump::new();
	let source = "true false";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);

	let true_token = parser.current().unwrap();
	assert_eq!(true_token.kind, TokenKind::Literal(Literal::True));

	parser.advance().unwrap();

	let false_token = parser.current().unwrap();
	assert_eq!(false_token.kind, TokenKind::Literal(Literal::False));
}

#[test]
fn test_current_expect_but_eof() {
	let bump = Bump::new();
	let source = "";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let parser = Parser::new(&bump, source, tokens);
	let result = parser.current_expect(TokenKind::Separator(Separator::Semicolon));
	assert_eq!(result, Err(AstError::UnexpectedEof.into()))
}

#[test]
fn test_current_expect() {
	let bump = Bump::new();
	let source = "true false";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);

	let result = parser.current_expect(TokenKind::Literal(Literal::True));
	assert!(result.is_ok());

	parser.advance().unwrap();

	let result = parser.current_expect(TokenKind::Literal(Literal::False));
	assert!(result.is_ok());
}

#[test]
fn test_current_expect_but_different() {
	let bump = Bump::new();
	let source = "true";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let parser = Parser::new(&bump, source, tokens);

	let result = parser.current_expect(TokenKind::Literal(Literal::False));
	assert!(result.is_err());

	assert!(result.is_err());
}

#[test]
fn test_current_precedence_but_eof() {
	let bump = Bump::new();
	let source = "";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let parser = Parser::new(&bump, source, tokens);
	let result = parser.current_precedence();
	assert_eq!(result, Ok(Precedence::None))
}

#[test]
fn test_current_precedence() {
	let bump = Bump::new();
	let source = "+";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let parser = Parser::new(&bump, source, tokens);
	let result = parser.current_precedence();
	assert_eq!(result, Ok(Precedence::Term))
}

#[test]
fn test_between_precedence() {
	let bump = Bump::new();
	let source = "BETWEEN";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let parser = Parser::new(&bump, source, tokens);
	let result = parser.current_precedence();
	assert_eq!(result, Ok(Precedence::Comparison))
}

#[test]
fn test_parse_between_expression() {
	let bump = Bump::new();
	let source = "x BETWEEN 1 AND 10";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Between(between)) = result[0].nodes.first() else {
		panic!("not between")
	};
	assert_eq!(between.value.as_identifier().text(), "x");
	let Ast::Literal(AstLiteral::Number(lower_number)) = &*between.lower else {
		panic!("not number")
	};
	assert_eq!(lower_number.value(), "1");
	let Ast::Literal(AstLiteral::Number(upper_number)) = &*between.upper else {
		panic!("not number")
	};
	assert_eq!(upper_number.value(), "10");
}

#[test]
fn test_pipe_operator_simple() {
	let bump = Bump::new();
	let source = "from users | sort {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let statement = &result[0];
	assert_eq!(statement.len(), 2);

	assert!(matches!(statement[0], Ast::From(_)));
	assert!(matches!(statement[1], Ast::Sort(_)));
}

#[test]
fn test_pipe_operator_multiple() {
	let bump = Bump::new();
	let source = "from users | filter {age > 18} | sort {name} | take {10}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let statement = &result[0];
	assert_eq!(statement.len(), 4);

	assert!(matches!(statement[0], Ast::From(_)));
	assert!(matches!(statement[1], Ast::Filter(_)));
	assert!(matches!(statement[2], Ast::Sort(_)));
	assert!(matches!(statement[3], Ast::Take(_)));
}

#[test]
fn test_pipe_with_system_tables() {
	let bump = Bump::new();
	let source = "from system::tables | sort {id}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let statement = &result[0];
	assert_eq!(statement.len(), 2);

	assert!(matches!(statement[0], Ast::From(_)));
	assert!(matches!(statement[1], Ast::Sort(_)));
}

#[test]
fn test_newline_still_works() {
	let bump = Bump::new();
	let source = "from users\nsort {name}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let statement = &result[0];
	assert_eq!(statement.len(), 2);

	assert!(matches!(statement[0], Ast::From(_)));
	assert!(matches!(statement[1], Ast::Sort(_)));
}

#[test]
fn test_output_prefix_first_statement() {
	let bump = Bump::new();
	let source = "OUTPUT FROM users; FROM orders";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 2);
	assert!(result[0].is_output, "First statement should have is_output = true");
	assert!(!result[1].is_output, "Second statement should have is_output = false");
	assert!(matches!(result[0].nodes[0], Ast::From(_)));
	assert!(matches!(result[1].nodes[0], Ast::From(_)));
}

#[test]
fn test_output_prefix_not_present() {
	let bump = Bump::new();
	let source = "FROM users; FROM orders";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 2);
	assert!(!result[0].is_output);
	assert!(!result[1].is_output);
}

#[test]
fn test_output_prefix_multiple() {
	let bump = Bump::new();
	let source = "OUTPUT FROM users; OUTPUT FROM products; FROM orders";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 3);
	assert!(result[0].is_output);
	assert!(result[1].is_output);
	assert!(!result[2].is_output);
}

#[test]
fn test_mixed_pipe_and_newline() {
	let bump = Bump::new();
	let source = "from users | filter {age > 18}\nsort {name} | take {10}";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();

	assert_eq!(result.len(), 1);
	let statement = &result[0];
	assert_eq!(statement.len(), 4);

	assert!(matches!(statement[0], Ast::From(_)));
	assert!(matches!(statement[1], Ast::Filter(_)));
	assert!(matches!(statement[2], Ast::Sort(_)));
	assert!(matches!(statement[3], Ast::Take(_)));
}

#[test]
fn test_a_stray_token_in_braces_is_refused_where_it_stands() {
	let bump = Bump::new();
	let source = "MAP { 1 2 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let error = parse(&bump, source, tokens).unwrap_err();
	assert_eq!(error.code, "AST_005");
	assert_eq!(error.fragment.text(), "2");
	assert_eq!((error.fragment.line().0, error.fragment.column().0), (1, 9));
}

#[test]
fn test_an_aggregate_by_block_still_parses_after_the_projection_braces() {
	let bump = Bump::new();
	let source = "AGGREGATE { count(v) } BY { g }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens);
	assert!(result.is_ok(), "{result:?}");
}
