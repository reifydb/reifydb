// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;

use super::*;
use crate::token::{keyword::Keyword, tokenize};

#[test]
fn test_none() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "none").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));
	assert_eq!(tokens[0].fragment.text(), "none");
}

#[test]
fn test_none_case_insensitive() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "NONE").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));

	let tokens = tokenize(&bump, "None").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));

	let tokens = tokenize(&bump, "NoNe").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));
}

#[test]
fn test_none_with_trailing() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "none123").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "none123");

	let tokens = tokenize(&bump, "none_value").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "none_value");
}

#[test]
fn test_none_separated() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "none, none").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));
	assert_eq!(tokens[2].kind, TokenKind::Literal(Literal::None));
}

#[test]
fn test_none_in_expression() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "value == none").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Value));
	assert_eq!(tokens[0].fragment.text(), "value");
	assert_eq!(tokens[2].kind, TokenKind::Literal(Literal::None));
}
