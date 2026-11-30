// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{
	keyword::Keyword,
	operator::Operator,
	separator::Separator,
	token::{Literal, TokenKind},
	tokenize,
};
use crate::bump::Bump;

#[test]
fn test_tokenize_simple() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "MAP * FROM users").unwrap();
	assert_eq!(tokens.len(), 4);
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens[1].kind, TokenKind::Operator(Operator::Asterisk));
	assert_eq!(tokens[2].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens[3].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_with_whitespace() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "   MAP   *   FROM   users   ").unwrap();
	assert_eq!(tokens.len(), 4);
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens[1].kind, TokenKind::Operator(Operator::Asterisk));
	assert_eq!(tokens[2].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens[3].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_numbers() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "42 3.14 0x2A 0b1010 0o777").unwrap();
	assert_eq!(tokens.len(), 5);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].value(), "42");
	assert_eq!(tokens[1].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[1].value(), "3.14");
	assert_eq!(tokens[2].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[2].value(), "0x2A");
	assert_eq!(tokens[3].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[3].value(), "0b1010");
	assert_eq!(tokens[4].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[4].value(), "0o777");
}

#[test]
fn test_tokenize_strings() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "'hello' \"world\"").unwrap();
	assert_eq!(tokens.len(), 2);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].value(), "hello");
	assert_eq!(tokens[1].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[1].value(), "world");
}

#[test]
fn test_tokenize_variables() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "$1 + $user_id").unwrap();
	assert_eq!(tokens.len(), 3);
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[1].kind, TokenKind::Operator(Operator::Plus));
	assert_eq!(tokens[2].kind, TokenKind::Variable);
}

#[test]
fn test_tokenize_operators() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "a >= b && c != d").unwrap();
	assert_eq!(tokens.len(), 7);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[1].kind, TokenKind::Operator(Operator::RightAngleEqual));
	assert_eq!(tokens[2].kind, TokenKind::Identifier);
	assert_eq!(tokens[3].kind, TokenKind::Operator(Operator::DoubleAmpersand));
	assert_eq!(tokens[4].kind, TokenKind::Identifier);
	assert_eq!(tokens[5].kind, TokenKind::Operator(Operator::BangEqual));
	assert_eq!(tokens[6].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_keywords_case_insensitive() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "map Map MAP").unwrap();
	assert_eq!(tokens.len(), 3);
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens[1].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens[2].kind, TokenKind::Keyword(Keyword::Map));
}

#[test]
fn test_tokenize_comptokenize_query() {
	let bump = Bump::new();
	let query = "MAP name, age FROM users WHERE age > 18 AND status = 'active'";
	let tokens = tokenize(&bump, query).unwrap();

	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens[1].kind, TokenKind::Identifier);
	assert_eq!(tokens[2].kind, TokenKind::Separator(Separator::Comma));
	assert_eq!(tokens[3].kind, TokenKind::Identifier);
	assert_eq!(tokens[4].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens[5].kind, TokenKind::Identifier);
	assert_eq!(tokens[6].kind, TokenKind::Identifier);
	assert_eq!(tokens[7].kind, TokenKind::Identifier);
	assert_eq!(tokens[8].kind, TokenKind::Operator(Operator::RightAngle));
	assert_eq!(tokens[9].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[10].kind, TokenKind::Operator(Operator::And));
	assert_eq!(tokens[11].kind, TokenKind::Identifier);
	assert_eq!(tokens[12].kind, TokenKind::Operator(Operator::Equal));
	assert_eq!(tokens[13].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[13].value(), "active");
}

#[test]
fn test_tokenize_desc_keyword() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "DESC").unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Desc));
}

#[test]
fn test_tokenize_single_char_identifier() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "a").unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].value(), "a");
}

#[test]
fn test_tokenize_boolean_literals() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "true false TRUE FALSE").unwrap();
	assert_eq!(tokens.len(), 4);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens[1].kind, TokenKind::Literal(Literal::False));
	assert_eq!(tokens[2].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens[3].kind, TokenKind::Literal(Literal::False));
}

#[test]
fn test_tokenize_inline_comment() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "MAP * FROM users # comment").unwrap();
	assert_eq!(tokens.len(), 4);
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens[1].kind, TokenKind::Operator(Operator::Asterisk));
	assert_eq!(tokens[2].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens[3].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_comment_only() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "# just a comment").unwrap();
	assert_eq!(tokens.len(), 0);
}

#[test]
fn test_tokenize_hash_in_string_literal() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "'hello # world'").unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].value(), "hello # world");
}

#[test]
fn test_tokenize_comment_between_lines() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "MAP *\n# comment\nFROM users").unwrap();
	assert_eq!(tokens.len(), 4);
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens[1].kind, TokenKind::Operator(Operator::Asterisk));
	assert_eq!(tokens[2].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens[3].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_empty_comment() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "#\nMAP *").unwrap();
	assert_eq!(tokens.len(), 2);
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens[1].kind, TokenKind::Operator(Operator::Asterisk));
}
