// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;

use super::*;
use crate::token::tokenize;

#[test]
fn test_boolean_true() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "true").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens[0].fragment.text(), "true");
}

#[test]
fn test_boolean_false() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "false").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::False));
	assert_eq!(tokens[0].fragment.text(), "false");
}

#[test]
fn test_boolean_case_insensitive() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "TRUE").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));

	let tokens = tokenize(&bump, "False").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::False));

	let tokens = tokenize(&bump, "TrUe").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
}

#[test]
fn test_boolean_with_trailing() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "true123").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "true123");

	let tokens = tokenize(&bump, "false_value").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "false_value");
}

#[test]
fn test_boolean_separated() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "true false").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens[1].kind, TokenKind::Literal(Literal::False));

	let tokens = tokenize(&bump, "true,false").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens[2].kind, TokenKind::Literal(Literal::False));
}
