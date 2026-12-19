// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::tokenize;

#[test]
fn test_variable_basic() {
	let shared_source: Arc<str> = Arc::from("$name");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Variable);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "$name");

	let shared_source: Arc<str> = Arc::from("$user_id");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Variable);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "$user_id");

	let shared_source: Arc<str> = Arc::from("$_private");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Variable);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "$_private");
}

#[test]
fn test_variable_with_numbers() {
	let shared_source: Arc<str> = Arc::from("$var123");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Variable);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "$var123");

	let shared_source: Arc<str> = Arc::from("$test_2");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Variable);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "$test_2");
}

#[test]
fn test_numeric_variables() {
	let shared_source: Arc<str> = Arc::from("$1");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Variable);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "$1");

	let shared_source: Arc<str> = Arc::from("$42");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Variable);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "$42");
}
