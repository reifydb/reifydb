// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::token::{keyword::Keyword, tokenize};

#[test]
fn test_none() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("none");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));
	assert_eq!(tokens[0].fragment.text(), "none");
}

#[test]
fn test_none_case_insensitive() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("NONE");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));

	let shared_source: Arc<str> = Arc::from("None");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));

	let shared_source: Arc<str> = Arc::from("NoNe");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));
}

#[test]
fn test_none_with_trailing() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("none123");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "none123");

	let shared_source: Arc<str> = Arc::from("none_value");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "none_value");
}

#[test]
fn test_none_separated() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("none, none");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::None));
	assert_eq!(tokens[2].kind, TokenKind::Literal(Literal::None));
}

#[test]
fn test_none_in_expression() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("value == none");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Value));
	assert_eq!(tokens[0].fragment.text(), "value");
	assert_eq!(tokens[2].kind, TokenKind::Literal(Literal::None));
}
