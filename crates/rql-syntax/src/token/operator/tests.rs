// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use super::*;
use crate::token::tokenize;

#[test]
fn test_parse_operator_invalid() {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from("foobar rest");
	let tokens = tokenize(&bump, &shared_source).unwrap();
	assert_eq!(tokens[0].kind, TokenKind::Identifier);
}

fn check_operator(op: Operator, symbol: &str) {
	let bump = Bump::new();
	let input_str = format!("{symbol} rest");
	let shared_source: Arc<str> = Arc::from(&*input_str);
	let tokens = tokenize(&bump, &shared_source).unwrap();

	assert!(tokens.len() >= 2);
	assert_eq!(TokenKind::Operator(op), tokens[0].kind, "type mismatch for symbol: {}", symbol);
	assert_eq!(tokens[0].fragment.text(), symbol);
	assert_eq!(tokens[0].fragment.column().0, 1);
	assert_eq!(tokens[0].fragment.line().0, 1);
}

macro_rules! generate_test {
        ($($name:ident => ($variant:ident, $symbol:literal)),*) => {
            $(
                #[test]
                fn $name() {
                    check_operator(Operator::$variant, $symbol);
                }
            )*
        };
    }

generate_test! {
	test_operator_open_paren => (OpenParen, "("),
	test_operator_close_paren => (CloseParen, ")"),
	test_operator_open_bracket => (OpenBracket, "["),
	test_operator_close_bracket => (CloseBracket, "]"),
	test_operator_open_curly => (OpenCurly, "{"),
	test_operator_close_curly => (CloseCurly, "}"),

	test_operator_left_angle => (LeftAngle, "<"),
	test_operator_double_left_angle => (DoubleLeftAngle, "<<"),
	test_operator_left_angle_equal => (LeftAngleEqual, "<="),
	test_operator_right_angle => (RightAngle, ">"),
	test_operator_double_right_angle => (DoubleRightAngle, ">>"),
	test_operator_right_angle_equal => (RightAngleEqual, ">="),
	test_operator_dot => (Dot, "."),
	test_operator_colon => (Colon, ":"),
	test_operator_double_colon => (DoubleColon, "::"),
	test_operator_colon_equal => (ColonEqual, ":="),
	test_operator_double_dot => (DoubleDot, ".."),
	test_operator_plus => (Plus, "+"),
	test_operator_minus => (Minus, "-"),
	test_operator_asterisk => (Asterisk, "*"),
	test_operator_slash => (Slash, "/"),
	test_operator_ampersand => (Ampersand, "&"),
	test_operator_double_ampersand => (DoubleAmpersand, "&&"),
	test_operator_pipe => (Pipe, "|"),
	test_operator_double_pipe => (DoublePipe, "||"),
	test_operator_caret => (Caret, "^"),
	test_operator_percent => (Percent, "%"),
	test_operator_equal => (Equal, "="),
	test_operator_double_equal => (DoubleEqual, "=="),
	test_operator_arrow => (Arrow, "=>"),
	test_operator_bang => (Bang, "!"),
	test_operator_bang_equal => (BangEqual, "!="),
	test_operator_question_mark => (QuestionMark, "?"),
	test_operator_as => (As, "as"),
	test_operator_and => (And, "and"),
	test_operator_or => (Or, "or"),
	test_operator_not => (Not, "not"),
	test_operator_xor => (Xor, "xor")
}
