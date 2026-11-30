// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;

use super::*;
use crate::token::tokenize;

#[test]
fn test_variable_basic() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "$name").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$name");

	let tokens = tokenize(&bump, "$user_id").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$user_id");

	let tokens = tokenize(&bump, "$_private").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$_private");
}

#[test]
fn test_variable_with_numbers() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "$var123").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$var123");

	let tokens = tokenize(&bump, "$test_2").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$test_2");
}

#[test]
fn test_numeric_variables() {
	let bump = Bump::new();

	let tokens = tokenize(&bump, "$1").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$1");

	let tokens = tokenize(&bump, "$42").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Variable);
	assert_eq!(tokens[0].fragment.text(), "$42");
}
