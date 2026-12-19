// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::token::tokenize;

#[test]
fn test_variable_basic() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("$name");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$name");

	let shared_source: Arc<str> = Arc::from("$user_id");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$user_id");

	let shared_source: Arc<str> = Arc::from("$_private");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$_private");
}

#[test]
fn test_variable_with_numbers() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("$var123");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$var123");

	let shared_source: Arc<str> = Arc::from("$test_2");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$test_2");
}

#[test]
fn test_numeric_variables() {
	let bump = Bump::new();

	let shared_source: Arc<str> = Arc::from("$1");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$1");

	let shared_source: Arc<str> = Arc::from("$42");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$42");
}
