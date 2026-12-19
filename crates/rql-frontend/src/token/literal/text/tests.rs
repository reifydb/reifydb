// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::token::{token::Literal, tokenize};

#[test]
fn test_text_single_quotes() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("'hello'");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].fragment.text(), "hello");
}

#[test]
fn test_text_double_quotes() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("\"hello\"");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].fragment.text(), "hello");
}

#[test]
fn test_text_single_quotes_with_double_inside() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("'some text\"xx\"no problem'");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].fragment.text(), "some text\"xx\"no problem");
}

#[test]
fn test_text_double_quotes_with_single_inside() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("\"some text'xx'no problem\"");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].fragment.text(), "some text'xx'no problem");
}

#[test]
fn test_text_with_trailing() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("'data' 123");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].fragment.text(), "data");
	assert_eq!(tokens[1].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[1].fragment.text(), "123");
}

#[test]
fn test_text_double_quotes_with_trailing() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("\"data\" 123");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].fragment.text(), "data");
	assert_eq!(tokens[1].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[1].fragment.text(), "123");
}

#[test]
fn test_text_single_unterminated_fails() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("'not closed");
	let tokens = tokenize(&bump, &shared_source);

	assert!(tokens.is_err() || tokens.unwrap().iter().all(|t| !matches!(t.kind, TokenKind::Literal(Literal::Text))));
}

#[test]
fn test_text_double_unterminated_fails() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("\"not closed");
	let tokens = tokenize(&bump, &shared_source);

	assert!(tokens.is_err() || tokens.unwrap().iter().all(|t| !matches!(t.kind, TokenKind::Literal(Literal::Text))));
}

#[test]
fn test_text_empty_single_quotes() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("''");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].fragment.text(), "");
}

#[test]
fn test_text_empty_double_quotes() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("\"\"");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].fragment.text(), "");
}

#[test]
fn test_text_mixed_quotes_comptokenize() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("'He said \"Hello\" and she replied \"Hi\"'");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].fragment.text(), "He said \"Hello\" and she replied \"Hi\"");
}

#[test]
fn test_text_multiple_nested_quotes() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("\"It's a 'nice' day, isn't it?\"");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Text));
	assert_eq!(tokens[0].fragment.text(), "It's a 'nice' day, isn't it?");
}
