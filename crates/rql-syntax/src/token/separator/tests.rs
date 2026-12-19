// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::token::tokenize;

#[test]
fn test_parse_separator_invalid() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("foobar rest");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
}

fn check_separator(op: Separator, symbol: &str) {
	let bump = Bump::new();
	let input_str = format!("{symbol} rest");
	let shared_source: Arc<str> = Arc::from(&*input_str);
	let tokens = tokenize(&bump, &shared_source).unwrap();

	assert!(tokens.len() >= 2);
	assert_eq!(TokenKind::Separator(op), tokens[0].kind, "type mismatch for symbol: {}", symbol);
	assert_eq!(tokens[0].fragment.text(), symbol);
	assert_eq!(tokens[0].fragment.column().0, 1);
	assert_eq!(tokens[0].fragment.line().0, 1);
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
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("\n rest");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens.len(), 1);
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
	assert_eq!(tokens[0].fragment.text(), "rest");
	assert_eq!(tokens[0].fragment.line().0, 2);
	assert_eq!(tokens[0].fragment.column().0, 2);
}
