// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::token::tokenize;

#[test]
fn test_boolean_true() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("true");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens[0].fragment.text(), "true");
}

#[test]
fn test_boolean_false() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("false");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::False));
	assert_eq!(tokens[0].fragment.text(), "false");
}

#[test]
fn test_boolean_case_insensitive() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("TRUE");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));

	let shared_source: Arc<str> = Arc::from("False");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::False));

	let shared_source: Arc<str> = Arc::from("TrUe");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
}

#[test]
fn test_boolean_with_trailing() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("true123");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "true123");

	let shared_source: Arc<str> = Arc::from("false_value");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "false_value");
}

#[test]
fn test_boolean_separated() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("true false");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens[1].kind, TokenKind::Literal(Literal::False));

	let shared_source: Arc<str> = Arc::from("true,false");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::True));
	assert_eq!(tokens[2].kind, TokenKind::Literal(Literal::False));
}
