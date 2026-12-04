// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;

use super::*;
use crate::token::{operator::Operator, tokenize};

#[test]
fn test_decimal_integer() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "42").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "42");
}

#[test]
fn test_decimal_float() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "3.14").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "3.14");
}

#[test]
fn test_decimal_with_underscores() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "1_234_567").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "1_234_567");
}

#[test]
fn test_scientific_notation() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "1.23e10").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "1.23e10");

	let tokens = tokenize(&bump, "5E-3").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "5E-3");
}

#[test]
fn test_hex_number() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "0x2A").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "0x2A");

	let tokens = tokenize(&bump, "0xDEAD_BEEF").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "0xDEAD_BEEF");
}

#[test]
fn test_binary_number() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "0b1010").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "0b1010");

	let tokens = tokenize(&bump, "0b1111_0000").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "0b1111_0000");
}

#[test]
fn test_octal_number() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "0o777").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "0o777");

	let tokens = tokenize(&bump, "0o12_34").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "0o12_34");
}

#[test]
fn test_leading_dot() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, ".5").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), ".5");
}

#[test]
fn test_leading_dot_decimal_with_identifier() {
	let bump = Bump::new();

	let tokens = tokenize(&bump, ".5sec").unwrap();
	assert_eq!(tokens.len(), 2);
	assert_eq!(tokens[0].kind, TokenKind::Operator(Operator::Dot));
	assert_eq!(tokens[1].kind, TokenKind::Identifier);
	assert_eq!(tokens[1].fragment.text(), "5sec");
}

#[test]
fn test_leading_dot_decimal_standalone() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, ".5").unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), ".5");
}

#[test]
fn test_number_with_trailing() {
	let bump = Bump::new();

	let tokens = tokenize(&bump, "42abc").unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "42abc");

	let tokens = tokenize(&bump, "42 abc").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Number));
	assert_eq!(tokens[0].fragment.text(), "42");
}

#[test]
fn test_invalid_numbers() {
	let bump = Bump::new();
	let result = tokenize(&bump, "0x_FF");
	assert!(result.is_err() || result.unwrap()[0].fragment.text() != "0x_FF");

	let result = tokenize(&bump, "0b102");
	assert!(result.is_ok());
	let tokens = result.unwrap();
	assert_eq!(tokens[0].fragment.text(), "0b10");
	assert_eq!(tokens[1].fragment.text(), "2");
}
