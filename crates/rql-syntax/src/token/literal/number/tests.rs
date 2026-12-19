// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::{operator::Operator, tokenize};

#[test]
fn test_decimal_integer() {
	let shared_source: Arc<str> = Arc::from("42");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "42");
}

#[test]
fn test_decimal_float() {
	let shared_source: Arc<str> = Arc::from("3.14");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "3.14");
}

#[test]
fn test_decimal_with_underscores() {
	let shared_source: Arc<str> = Arc::from("1_234_567");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "1_234_567");
}

#[test]
fn test_scientific_notation() {
	let shared_source: Arc<str> = Arc::from("1.23e10");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "1.23e10");

	let shared_source: Arc<str> = Arc::from("5E-3");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "5E-3");
}

#[test]
fn test_hex_number() {
	let shared_source: Arc<str> = Arc::from("0x2A");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0x2A");

	let shared_source: Arc<str> = Arc::from("0xDEAD_BEEF");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0xDEAD_BEEF");
}

#[test]
fn test_binary_number() {
	let shared_source: Arc<str> = Arc::from("0b1010");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0b1010");

	let shared_source: Arc<str> = Arc::from("0b1111_0000");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0b1111_0000");
}

#[test]
fn test_octal_number() {
	let shared_source: Arc<str> = Arc::from("0o777");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0o777");

	let shared_source: Arc<str> = Arc::from("0o12_34");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0o12_34");
}

#[test]
fn test_leading_dot() {
	let shared_source: Arc<str> = Arc::from(".5");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), ".5");
}

#[test]
fn test_leading_dot_decimal_with_identifier() {
	let shared_source: Arc<str> = Arc::from(".5sec");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 2);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Operator(Operator::Dot));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[1]), "5sec");
}

#[test]
fn test_leading_dot_decimal_standalone() {
	let shared_source: Arc<str> = Arc::from(".5");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), ".5");
}

#[test]
fn test_number_with_trailing() {
	let shared_source: Arc<str> = Arc::from("42abc");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "42abc");

	let shared_source: Arc<str> = Arc::from("42 abc");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "42");
}

#[test]
fn test_invalid_numbers() {
	let shared_source: Arc<str> = Arc::from("0x_FF");
	let result = tokenize(Arc::clone(&shared_source));
	assert!(result.is_err() || result.as_ref().is_ok_and(|tokens| tokens.text(&tokens.as_slice()[0]) != "0x_FF"));

	let shared_source: Arc<str> = Arc::from("0b102");
	let result = tokenize(Arc::clone(&shared_source));
	assert!(result.is_ok());
	let tokens = result.unwrap();
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "0b10");
	assert_eq!(tokens.text(&tokens.as_slice()[1]), "2");
}
