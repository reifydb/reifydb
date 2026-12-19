// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::token::{
	token::{Literal, TokenKind},
	tokenize,
};

#[test]
fn test_identifier() {
	let shared_source: Arc<str> = Arc::from("user_referral");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "user_referral");
}

#[test]
fn test_quoted_identifier_simple() {
	let shared_source: Arc<str> = Arc::from("`my-identifier`");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "my-identifier");
}

#[test]
fn test_quoted_identifier_with_spaces() {
	let shared_source: Arc<str> = Arc::from("`my table name`");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "my table name");
}

#[test]
fn test_quoted_identifier_with_special_chars() {
	let shared_source: Arc<str> = Arc::from("`user@domain.com`");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "user@domain.com");
}

#[test]
fn test_quoted_identifier_starting_with_digit() {
	let shared_source: Arc<str> = Arc::from("`123-table`");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "123-table");
}

#[test]
fn test_quoted_identifier_empty() {
	let shared_source: Arc<str> = Arc::from("``");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "");
}

#[test]
fn test_quoted_identifier_unterminated() {
	let shared_source: Arc<str> = Arc::from("`unclosed");
	let tokens = tokenize(Arc::clone(&shared_source));
	assert!(tokens.is_err() || tokens.unwrap().as_slice().iter().all(|t| !matches!(t.kind, TokenKind::Identifier)));
}

#[test]
fn test_digit_starting_identifier_10min() {
	let shared_source: Arc<str> = Arc::from("10min");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "10min");
}

#[test]
fn test_digit_starting_identifier_5sec() {
	let shared_source: Arc<str> = Arc::from("5sec");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "5sec");
}

#[test]
fn test_digit_starting_identifier_with_underscore() {
	let shared_source: Arc<str> = Arc::from("10_min");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "10_min");
}

#[test]
fn test_pure_number_still_number() {
	let shared_source: Arc<str> = Arc::from("42");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "42");
}

#[test]
fn test_hex_still_number() {
	let shared_source: Arc<str> = Arc::from("0xFF");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0xFF");
}

#[test]
fn test_binary_still_number() {
	let shared_source: Arc<str> = Arc::from("0b1010");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0b1010");
}

#[test]
fn test_scientific_still_number() {
	let shared_source: Arc<str> = Arc::from("1.23e10");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "1.23e10");
}

#[test]
fn test_float_with_trailing_identifier() {
	let shared_source: Arc<str> = Arc::from("3.14px");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 2);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "3.14");
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[1]), "px");
}
