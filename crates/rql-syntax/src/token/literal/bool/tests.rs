// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::tokenize;

#[test]
fn test_boolean_true() {
	let shared_source: Arc<str> = Arc::from("true");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "true");
}

#[test]
fn test_boolean_false() {
	let shared_source: Arc<str> = Arc::from("false");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::False));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "false");
}

#[test]
fn test_boolean_case_insensitive() {
	let shared_source: Arc<str> = Arc::from("TRUE");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::True));

	let shared_source: Arc<str> = Arc::from("False");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::False));

	let shared_source: Arc<str> = Arc::from("TrUe");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::True));
}

#[test]
fn test_boolean_with_trailing() {
	let shared_source: Arc<str> = Arc::from("true123");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "true123");

	let shared_source: Arc<str> = Arc::from("false_value");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "false_value");
}

#[test]
fn test_boolean_separated() {
	let shared_source: Arc<str> = Arc::from("true false");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Literal(Literal::False));

	let shared_source: Arc<str> = Arc::from("true,false");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens.as_slice()[2].kind, TokenKind::Literal(Literal::False));
}
