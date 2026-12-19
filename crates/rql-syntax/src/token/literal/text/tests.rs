// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::{token::Literal, tokenize};

#[test]
fn test_text_single_quotes() {
	let shared_source: Arc<str> = Arc::from("'hello'");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "hello");
}

#[test]
fn test_text_double_quotes() {
	let shared_source: Arc<str> = Arc::from("\"hello\"");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "hello");
}

#[test]
fn test_text_single_quotes_with_double_inside() {
	let shared_source: Arc<str> = Arc::from("'some text\"xx\"no problem'");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "some text\"xx\"no problem");
}

#[test]
fn test_text_double_quotes_with_single_inside() {
	let shared_source: Arc<str> = Arc::from("\"some text'xx'no problem\"");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "some text'xx'no problem");
}

#[test]
fn test_text_with_trailing() {
	let shared_source: Arc<str> = Arc::from("'data' 123");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "data");
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[1]), "123");
}

#[test]
fn test_text_double_quotes_with_trailing() {
	let shared_source: Arc<str> = Arc::from("\"data\" 123");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "data");
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[1]), "123");
}

#[test]
fn test_text_single_unterminated_fails() {
	let shared_source: Arc<str> = Arc::from("'not closed");
	let tokens = tokenize(Arc::clone(&shared_source));

	assert!(tokens.is_err()
		|| tokens.unwrap().as_slice().iter().all(|t| !matches!(t.kind, TokenKind::Literal(Literal::Text))));
}

#[test]
fn test_text_double_unterminated_fails() {
	let shared_source: Arc<str> = Arc::from("\"not closed");
	let tokens = tokenize(Arc::clone(&shared_source));

	assert!(tokens.is_err()
		|| tokens.unwrap().as_slice().iter().all(|t| !matches!(t.kind, TokenKind::Literal(Literal::Text))));
}

#[test]
fn test_text_empty_single_quotes() {
	let shared_source: Arc<str> = Arc::from("''");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "");
}

#[test]
fn test_text_empty_double_quotes() {
	let shared_source: Arc<str> = Arc::from("\"\"");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "");
}

#[test]
fn test_text_mixed_quotes_comptokenize() {
	let shared_source: Arc<str> = Arc::from("'He said \"Hello\" and she replied \"Hi\"'");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "He said \"Hello\" and she replied \"Hi\"");
}

#[test]
fn test_text_multiple_nested_quotes() {
	let shared_source: Arc<str> = Arc::from("\"It's a 'nice' day, isn't it?\"");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "It's a 'nice' day, isn't it?");
}
