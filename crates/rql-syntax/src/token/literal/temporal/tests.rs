// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::tokenize;

#[test]
fn test_temporal_date() {
	let shared_source: Arc<str> = Arc::from("@2024-01-15");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "2024-01-15");
}

#[test]
fn test_temporal_datetime() {
	let shared_source: Arc<str> = Arc::from("@2024-01-15T10:30:00");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "2024-01-15T10:30:00");
}

#[test]
fn test_temporal_with_timezone() {
	let shared_source: Arc<str> = Arc::from("@2024-01-15T10:30:00+05:30");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "2024-01-15T10:30:00+05:30");
}

#[test]
fn test_temporal_time_only() {
	let shared_source: Arc<str> = Arc::from("@10:30:00");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "10:30:00");
}

#[test]
fn test_temporal_with_microseconds() {
	let shared_source: Arc<str> = Arc::from("@2024-01-15T10:30:00.123456");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "2024-01-15T10:30:00.123456");
}

#[test]
fn test_temporal_alternative_format() {
	let shared_source: Arc<str> = Arc::from("@2024/01/15");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "2024/01/15");
}

#[test]
fn test_temporal_with_trailing() {
	let shared_source: Arc<str> = Arc::from("@2024-01-15 rest");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Literal(Literal::Temporal));
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "2024-01-15");
	assert_eq!(tokens.as_slice()[1].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[1]), "rest");
}

#[test]
fn test_invalid_temporal() {
	let shared_source: Arc<str> = Arc::from("@");
	let result = tokenize(Arc::clone(&shared_source));
	assert!(result.is_err(), "@ alone should fail to tokenize");

	let shared_source: Arc<str> = Arc::from("@#invalid");
	let result = tokenize(Arc::clone(&shared_source));
	assert!(result.is_err(), "@# should fail to tokenize as # is not valid");

	let shared_source: Arc<str> = Arc::from("@ 2024");
	let result = tokenize(Arc::clone(&shared_source));
	assert!(result.is_err(), "@ followed by space should fail to tokenize");
}
