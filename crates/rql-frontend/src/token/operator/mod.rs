// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::LazyLock};

use super::{
	cursor::Cursor,
	identifier::is_identifier_char,
	token::{Token, TokenKind},
};

macro_rules! operator {
    (
        $( $value:ident => $tag:literal ),*
    ) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Operator {  $( $value ),* }

        impl Operator {
            pub fn as_str(&self) -> &'static str {
                match self {
                    $( Operator::$value => $tag ),*
                }
            }
        }
    };
}

operator! {
    OpenParen        => "(",
    CloseParen       => ")",
    OpenBracket      => "[",
    CloseBracket     => "]",
    OpenCurly        => "{",
    CloseCurly      => "}",
    LeftAngle        => "<",
    DoubleLeftAngle  => "<<",
    LeftAngleEqual   => "<=",
    RightAngle       => ">",
    DoubleRightAngle => ">>",
    RightAngleEqual  => ">=",
    Dot              => ".",
    Colon            => ":",
    DoubleColon      => "::",
    ColonEqual       => ":=",
    DoubleDot        => "..",
    Plus             => "+",
    Minus            => "-",
    Asterisk         => "*",
    Slash            => "/",
    Ampersand        => "&",
    DoubleAmpersand  => "&&",
    Pipe             => "|",
    DoublePipe       => "||",
    Caret            => "^",
    Percent          => "%",
    Equal            => "=",
    DoubleEqual      => "==",
    Arrow            => "=>",
    Bang             => "!",
    BangEqual        => "!=",
    QuestionMark     => "?",
    As               => "as",
    And              => "and",
    Or               => "or",
    Not              => "not",
    Xor              => "xor"
}

static SINGLE_CHAR_OPERATORS: LazyLock<HashMap<char, Operator>> = LazyLock::new(|| {
	let mut map = HashMap::new();
	map.insert('(', Operator::OpenParen);
	map.insert(')', Operator::CloseParen);
	map.insert('[', Operator::OpenBracket);
	map.insert(']', Operator::CloseBracket);
	map.insert('{', Operator::OpenCurly);
	map.insert('}', Operator::CloseCurly);
	map.insert('<', Operator::LeftAngle);
	map.insert('>', Operator::RightAngle);
	map.insert('.', Operator::Dot);
	map.insert(':', Operator::Colon);
	map.insert('+', Operator::Plus);
	map.insert('-', Operator::Minus);
	map.insert('*', Operator::Asterisk);
	map.insert('/', Operator::Slash);
	map.insert('&', Operator::Ampersand);
	map.insert('|', Operator::Pipe);
	map.insert('^', Operator::Caret);
	map.insert('%', Operator::Percent);
	map.insert('=', Operator::Equal);
	map.insert('!', Operator::Bang);
	map.insert('?', Operator::QuestionMark);
	map
});

static WORD_OPERATORS: LazyLock<HashMap<&'static str, Operator>> = LazyLock::new(|| {
	let mut map = HashMap::new();
	map.insert("AS", Operator::As);
	map.insert("AND", Operator::And);
	map.insert("OR", Operator::Or);
	map.insert("NOT", Operator::Not);
	map.insert("XOR", Operator::Xor);
	map
});

pub fn scan_operator<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	let ch = cursor.peek()?;

	let multi_char_op = match ch {
		'<' => {
			if cursor.peek_str(2) == "<<" {
				cursor.consume_str("<<");
				Some(Operator::DoubleLeftAngle)
			} else if cursor.peek_str(2) == "<=" {
				cursor.consume_str("<=");
				Some(Operator::LeftAngleEqual)
			} else {
				None
			}
		}
		'>' => {
			if cursor.peek_str(2) == ">>" {
				cursor.consume_str(">>");
				Some(Operator::DoubleRightAngle)
			} else if cursor.peek_str(2) == ">=" {
				cursor.consume_str(">=");
				Some(Operator::RightAngleEqual)
			} else {
				None
			}
		}
		':' => {
			if cursor.peek_str(2) == "::" {
				cursor.consume_str("::");
				Some(Operator::DoubleColon)
			} else if cursor.peek_str(2) == ":=" {
				cursor.consume_str(":=");
				Some(Operator::ColonEqual)
			} else {
				None
			}
		}
		'.' => {
			if cursor.peek_str(2) == ".." {
				cursor.consume_str("..");
				Some(Operator::DoubleDot)
			} else {
				None
			}
		}
		'&' => {
			if cursor.peek_str(2) == "&&" {
				cursor.consume_str("&&");
				Some(Operator::DoubleAmpersand)
			} else {
				None
			}
		}
		'|' => {
			if cursor.peek_str(2) == "||" {
				cursor.consume_str("||");
				Some(Operator::DoublePipe)
			} else {
				None
			}
		}
		'=' => {
			if cursor.peek_str(2) == "==" {
				cursor.consume_str("==");
				Some(Operator::DoubleEqual)
			} else if cursor.peek_str(2) == "=>" {
				cursor.consume_str("=>");
				Some(Operator::Arrow)
			} else {
				None
			}
		}
		'!' => {
			if cursor.peek_str(2) == "!=" {
				cursor.consume_str("!=");
				Some(Operator::BangEqual)
			} else {
				None
			}
		}
		_ => None,
	};

	if let Some(op) = multi_char_op {
		return Some(Token {
			kind: TokenKind::Operator(op),
			fragment: cursor.make_fragment(start_pos, start_line, start_column),
		});
	}

	if ch.is_ascii_alphabetic() {
		let remaining = cursor.remaining_input();
		let word_len =
			remaining.chars().take_while(|&c| is_identifier_char(c)).map(|c| c.len_utf8()).sum::<usize>();
		let word = &remaining[..word_len];
		let uppercase_word = word.to_uppercase();

		if let Some(&op) = WORD_OPERATORS.get(uppercase_word.as_str()) {
			let next_char = cursor.peek_ahead(word.chars().count());
			if next_char.is_none_or(|ch| !is_identifier_char(ch)) {
				for _ in 0..word.chars().count() {
					cursor.consume();
				}
				return Some(Token {
					kind: TokenKind::Operator(op),
					fragment: cursor.make_fragment(start_pos, start_line, start_column),
				});
			}
		}
		return None;
	}

	if let Some(&op) = SINGLE_CHAR_OPERATORS.get(&ch) {
		cursor.consume();
		Some(Token {
			kind: TokenKind::Operator(op),
			fragment: cursor.make_fragment(start_pos, start_line, start_column),
		})
	} else {
		None
	}
}

#[cfg(test)]
pub mod tests;
