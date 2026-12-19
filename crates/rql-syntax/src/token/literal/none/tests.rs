// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::{keyword::Keyword, tokenize};

#[test]
fn test_none() {
	let shared_source: Arc<str> = Arc::from("none");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::None));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "none");
}

#[test]
fn test_none_case_insensitive() {
	let shared_source: Arc<str> = Arc::from("NONE");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::None));

	let shared_source: Arc<str> = Arc::from("None");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::None));

	let shared_source: Arc<str> = Arc::from("NoNe");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::None));
}

#[test]
fn test_none_with_trailing() {
	let shared_source: Arc<str> = Arc::from("none123");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "none123");

	let shared_source: Arc<str> = Arc::from("none_value");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "none_value");
}

#[test]
fn test_none_separated() {
	let shared_source: Arc<str> = Arc::from("none, none");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::None));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Literal(Literal::None));
}

#[test]
fn test_none_in_expression() {
	let shared_source: Arc<str> = Arc::from("value == none");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Value));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "value");
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Literal(Literal::None));
}
