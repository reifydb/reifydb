// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::tokenize;

#[test]
fn test_parse_separator_invalid() {
	let shared_source: Arc<str> = Arc::from("foobar rest");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
}

fn check_separator(op: Separator, symbol: &str) {
	let input_str = format!("{symbol} rest");
	let shared_source: Arc<str> = Arc::from(&*input_str);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();

	assert!(tokens.as_slice().len() >= 2);
	assert_eq!(TokenKind::Separator(op), tokens.as_slice()[0].kind, "type mismatch for symbol: {}", symbol);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), symbol);
	assert_eq!(tokens.as_slice()[0].span.column, 1);
	assert_eq!(tokens.as_slice()[0].span.line, 1);
}

macro_rules! generate_test {
        ($($name:ident => ($variant:ident, $symbol:literal)),*) => {
            $(
                #[test]
                fn $name() {
                    check_separator(Separator::$variant, $symbol);
                }
            )*
        };
    }

generate_test! {
    test_separator_semicolon => (Semicolon, ";"),
    test_separator_comma => (Comma, ",")
}

#[test]
fn test_separator_new_line() {
	let shared_source: Arc<str> = Arc::from("\n rest");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Identifier);
	assert_eq!(tokens.text(&tokens.as_slice()[0]), "rest");
	assert_eq!(tokens.as_slice()[0].span.line, 2);
	assert_eq!(tokens.as_slice()[0].span.column, 2);
}
