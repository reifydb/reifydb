// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;

use super::*;
use crate::token::tokenize;

#[test]
fn test_temporal_date() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "@2024-01-15").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens[0].fragment.text(), "2024-01-15");
}

#[test]
fn test_temporal_datetime() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "@2024-01-15T10:30:00").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens[0].fragment.text(), "2024-01-15T10:30:00");
}

#[test]
fn test_temporal_with_timezone() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "@2024-01-15T10:30:00+05:30").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens[0].fragment.text(), "2024-01-15T10:30:00+05:30");
}

#[test]
fn test_temporal_time_only() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "@10:30:00").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens[0].fragment.text(), "10:30:00");
}

#[test]
fn test_temporal_with_microseconds() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "@2024-01-15T10:30:00.123456").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens[0].fragment.text(), "2024-01-15T10:30:00.123456");
}

#[test]
fn test_temporal_alternative_format() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "@2024/01/15").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens[0].fragment.text(), "2024/01/15");
}

#[test]
fn test_temporal_with_trailing() {
	let bump = Bump::new();
	let tokens = tokenize(&bump, "@2024-01-15 rest").unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens[0].fragment.text(), "2024-01-15");
	assert_eq!(tokens[1].kind, TokenKind::Identifier);
	assert_eq!(tokens[1].fragment.text(), "rest");
}

#[test]
fn test_invalid_temporal() {
	let bump = Bump::new();
	let result = tokenize(&bump, "@");
	assert!(result.is_err(), "@ alone should fail to tokenize");

	let result = tokenize(&bump, "@#invalid");
	assert!(result.is_err(), "@# should fail to tokenize as # is not valid");

	let result = tokenize(&bump, "@ 2024");
	assert!(result.is_err(), "@ followed by space should fail to tokenize");
}
