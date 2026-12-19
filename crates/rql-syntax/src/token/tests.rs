// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::fragment::Fragment;

use super::{
	keyword::Keyword,
	operator::Operator,
	separator::Separator,
	token::{Literal, TokenKind},
	tokenize,
};

#[test]
fn test_tokenize_simple() {
	let shared_source: Arc<str> = Arc::from("MAP * FROM users");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 4);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Operator(Operator::Asterisk));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens.as_slice()[3].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_with_whitespace() {
	let shared_source: Arc<str> = Arc::from("   MAP   *   FROM   users   ");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 4);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Operator(Operator::Asterisk));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens.as_slice()[3].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_numbers() {
	let shared_source: Arc<str> = Arc::from("42 3.14 0x2A 0b1010 0o777");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 5);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "42");
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[1]), "3.14");
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[2]), "0x2A");
	assert_eq!(tokens.as_slice()[3].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[3]), "0b1010");
	assert_eq!(tokens.as_slice()[4].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[4]), "0o777");
}

#[test]
fn test_tokenize_strings() {
	let shared_source: Arc<str> = Arc::from("'hello' \"world\"");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 2);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "hello");
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[1]), "world");
}

#[test]
fn test_tokenize_variables() {
	let shared_source: Arc<str> = Arc::from("$1 + $user_id");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 3);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Variable);
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Operator(Operator::Plus));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Variable);
}

#[test]
fn test_tokenize_operators() {
	let shared_source: Arc<str> = Arc::from("a >= b && c != d");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 7);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Operator(Operator::RightAngleEqual));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[3].kind, TokenKind::Operator(Operator::DoubleAmpersand));
	assert_eq!(tokens.as_slice()[4].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[5].kind, TokenKind::Operator(Operator::BangEqual));
	assert_eq!(tokens.as_slice()[6].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_keywords_case_insensitive() {
	let shared_source: Arc<str> = Arc::from("map Map MAP");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 3);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Keyword(Keyword::Map));
}

#[test]
fn test_tokenize_comptokenize_query() {
	let query = "MAP name, age FROM users WHERE age > 18 AND status = 'active'";
	let shared_source: Arc<str> = Arc::from(query);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();

	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Separator(Separator::Comma));
	assert_eq!(tokens.as_slice()[3].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[4].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens.as_slice()[5].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[6].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[7].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[8].kind, TokenKind::Operator(Operator::RightAngle));
	assert_eq!(tokens.as_slice()[9].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.as_slice()[10].kind, TokenKind::Operator(Operator::And));
	assert_eq!(tokens.as_slice()[11].kind, TokenKind::Identifier);
	assert_eq!(tokens.as_slice()[12].kind, TokenKind::Operator(Operator::Equal));
	assert_eq!(tokens.as_slice()[13].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[13]), "active");
}

#[test]
fn test_tokenize_desc_keyword() {
	let shared_source: Arc<str> = Arc::from("DESC");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Desc));
}

#[test]
fn test_tokenize_single_char_identifier() {
	let shared_source: Arc<str> = Arc::from("a");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "a");
}

#[test]
fn test_tokenize_boolean_literals() {
	let shared_source: Arc<str> = Arc::from("true false TRUE FALSE");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 4);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Literal(Literal::False));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens.as_slice()[3].kind, TokenKind::Literal(Literal::False));
}

#[test]
fn test_tokenize_inline_comment() {
	let shared_source: Arc<str> = Arc::from("MAP * FROM users # comment");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 4);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Operator(Operator::Asterisk));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens.as_slice()[3].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_comment_only() {
	let shared_source: Arc<str> = Arc::from("# just a comment");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 0);
}

#[test]
fn test_tokenize_hash_in_string_literal() {
	let shared_source: Arc<str> = Arc::from("'hello # world'");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "hello # world");
}

#[test]
fn test_tokenize_comment_between_lines() {
	let shared_source: Arc<str> = Arc::from("MAP *\n# comment\nFROM users");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 4);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Operator(Operator::Asterisk));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Keyword(Keyword::From));
	assert_eq!(tokens.as_slice()[3].kind, TokenKind::Identifier);
}

#[test]
fn test_tokenize_empty_comment() {
	let shared_source: Arc<str> = Arc::from("#\nMAP *");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 2);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Map));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Operator(Operator::Asterisk));
}

#[test]
fn a_token_fragment_points_at_its_exact_source_range() {
	// a span that drifts from the source moves every error position
	let tokens = tokenize(Arc::from("from  users")).unwrap();
	let users = &tokens.as_slice()[1];
	assert_eq!(tokens.text(users), "users");
	let Fragment::Statement {
		range,
		line,
		column,
		..
	} = tokens.fragment(users)
	else {
		panic!("statement fragment")
	};
	assert_eq!((range, line.0, column.0), (6..11, 1, 7));
}

#[test]
fn a_quoted_token_keeps_its_text_inside_and_its_extent_outside_the_quotes() {
	// readers need the bare text, operator rql needs the quotes
	let tokens = tokenize(Arc::from("'abc'")).unwrap();
	let abc = &tokens.as_slice()[0];
	assert_eq!(tokens.text(abc), "abc");
	assert_eq!((abc.span.outer_start, abc.span.outer_end), (0, 5));
}

#[test]
fn every_fragment_shares_the_one_query_source() {
	// one Arc per query, never a copy of the text per token
	let tokens = tokenize(Arc::from("from users filter { a > 1 }")).unwrap();
	for token in tokens.as_slice() {
		let Fragment::Statement {
			source,
			..
		} = tokens.fragment(token)
		else {
			panic!("statement fragment")
		};
		assert!(Arc::ptr_eq(&source, tokens.source()));
	}
}
