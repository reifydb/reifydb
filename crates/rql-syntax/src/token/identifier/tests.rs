// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::token::{
	token::{Literal, TokenKind},
	tokenize,
};

#[test]
fn test_identifier() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("user_referral");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "user_referral");
}

#[test]
fn test_quoted_identifier_simple() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("`my-identifier`");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "my-identifier");
}

#[test]
fn test_quoted_identifier_with_spaces() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("`my table name`");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "my table name");
}

#[test]
fn test_quoted_identifier_with_special_chars() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("`user@domain.com`");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "user@domain.com");
}

#[test]
fn test_quoted_identifier_starting_with_digit() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("`123-table`");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "123-table");
}

#[test]
fn test_quoted_identifier_empty() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("``");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "");
}

#[test]
fn test_quoted_identifier_unterminated() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("`unclosed");
	let tokens = tokenize(&bump, &shared_source);
	assert!(tokens.is_err() || tokens.unwrap().iter().all(|t| !matches!(t.kind, TokenKind::Identifier)));
}

#[test]
fn test_digit_starting_identifier_10min() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("10min");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "10min");
}

#[test]
fn test_digit_starting_identifier_5sec() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("5sec");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "5sec");
}

#[test]
fn test_digit_starting_identifier_with_underscore() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("10_min");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "10_min");
}

#[test]
fn test_pure_number_still_number() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("42");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "42");
}

#[test]
fn test_hex_still_number() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("0xFF");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "0xFF");
}

#[test]
fn test_binary_still_number() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("0b1010");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "0b1010");
}

#[test]
fn test_scientific_still_number() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("1.23e10");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "1.23e10");
}

#[test]
fn test_float_with_trailing_identifier() {
	let bump = Bump::new();

	let shared_source: Arc<str> = Arc::from("3.14px");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 2);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "3.14");
	assert_eq!(tokens[1].kind, TokenKind::Identifier);
	assert_eq!(tokens[1].fragment.text(), "px");
}
