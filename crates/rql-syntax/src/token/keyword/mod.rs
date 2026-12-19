// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::LazyLock};

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
	reifydb_assertions,
};

use super::{
	cursor::Cursor,
	identifier::is_identifier_char,
	token::{Token, TokenKind},
};

pub const FOREVER: &str = "forever";

macro_rules! keyword {
    (
        $( $variant:ident => $string:literal ),* $(,)?
    ) => {

        #[derive(Debug, PartialEq, Eq, Clone, Copy)]
        pub enum Keyword {
            $( $variant ),*
        }

        impl Keyword {
            pub const ALL: &'static [(&'static str, Keyword)] = &[ $( ($string, Keyword::$variant) ),* ];

            pub fn as_str(&self) -> &'static str {
                match self {
                    $( Keyword::$variant => $string ),*
                }
            }
        }

        impl TryFrom<&str> for Keyword {
            type Error = ValueError;

            fn try_from(value: &str) -> Result<Self, ValueError> {
                reifydb_assertions! {
                    assert!(value.chars().all(|c| c.is_uppercase()), "keyword must be uppercase");
                }
                match value {
                    $( $string => Ok(Keyword::$variant) ),*,
                    _ => {
                        let message = "not a keyword".to_string();
                        Err(ValueError::from(TypeError::Ast {
                            kind: AstErrorKind::TokenizeError { message: message.clone() },
                            message,
                            fragment: Fragment::None,
                        }))
                    }
                }
            }
        }
    };
}

keyword! {
Map     => "MAP",
Extend  => "EXTEND",
By         => "BY",
From       => "FROM",
Aggregate  => "AGGREGATE",
Sort      => "SORT",
Distinct   => "DISTINCT",
Changes    => "CHANGES",
Take      => "TAKE",

Left       => "LEFT",
Inner      => "INNER",
Natural    => "NATURAL",
Join       => "JOIN",
Lookup     => "LOOKUP",
On         => "ON",
Using      => "USING",

Insert     => "INSERT",
Update     => "UPDATE",
Set        => "SET",
Delete     => "DELETE",

Let        => "LET",
If         => "IF",
Else       => "ELSE",
Loop       => "LOOP",
While      => "WHILE",
Break      => "BREAK",
Continue   => "CONTINUE",
Return     => "RETURN",

Udf        => "UDF",
Call       => "CALL",
Apply      => "APPLY",
Cast       => "CAST",

Describe   => "DESCRIBE",
Create     => "CREATE",
Alter      => "ALTER",
Drop       => "DROP",
Filter     => "FILTER",
Gate       => "GATE",
Window     => "WINDOW",


In         => "IN",
Between    => "BETWEEN",
With       => "WITH",

Namespace => "NAMESPACE",
Sequence => "SEQUENCE",
Series  => "SERIES",
Subscription => "SUBSCRIPTION",
Ephemeral => "EPHEMERAL",
Durable => "DURABLE",
Table  => "TABLE",
Ringbuffer => "RINGBUFFER",
Queue => "QUEUE",
Column => "COLUMN",
Partition => "PARTITION",
Truncate => "TRUNCATE",
Policy => "POLICY",
Property => "PROPERTY",
View => "VIEW",
Deferred => "DEFERRED",
Transactional => "TRANSACTIONAL",

Index => "INDEX",
Unique => "UNIQUE",
Primary => "PRIMARY",
Key => "KEY",
Asc => "ASC",
Desc => "DESC",
Value => "VALUE",

Exists => "EXISTS",
Replace => "REPLACE",
Cascade => "CASCADE",
Restrict => "RESTRICT",
To => "TO",
Rename => "RENAME",
Rownum => "ROWNUM",
Dictionary => "DICTIONARY",
For => "FOR",
Output => "OUTPUT",
Append => "APPEND",
Assert => "ASSERT",
Patch => "PATCH",
Enum => "ENUM",
Match => "MATCH",
Procedure => "PROCEDURE",
Event => "EVENT",
Handler => "HANDLER",
Dispatch => "DISPATCH",
Tag => "TAG",
Test => "TEST",
Tests => "TESTS",
Run => "RUN",
User => "USER",
Service => "SERVICE",
Role => "ROLE",
Grant => "GRANT",
Revoke => "REVOKE",
Require => "REQUIRE",
Enable => "ENABLE",
Disable => "DISABLE",
Function => "FUNCTION",
Session => "SESSION",
Feature => "FEATURE",
Add => "ADD",
Migration => "MIGRATION",
Migrate => "MIGRATE",
Rollback => "ROLLBACK",
Attribute => "ATTRIBUTE",
Authentication => "AUTHENTICATION",
Contains => "CONTAINS",
Remote => "REMOTE",
Error => "ERROR",
Returning => "RETURNING",
Source => "SOURCE",
Sink => "SINK",
Binding => "BINDING",
Http => "HTTP",
Grpc => "GRPC",
Ws => "WS",

Relationship => "RELATIONSHIP",
References => "REFERENCES",
Through => "THROUGH",
}

static KEYWORD_MAP: LazyLock<HashMap<&'static str, Keyword>> = LazyLock::new(|| Keyword::ALL.iter().copied().collect());

pub fn scan_keyword(cursor: &mut Cursor<'_>) -> Option<Token<TokenKind>> {
	let first_char = cursor.peek()?;
	if !first_char.is_ascii_alphabetic() {
		return None;
	}

	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	let remaining = cursor.remaining_input();
	let word_len = remaining.chars().take_while(|&c| is_identifier_char(c)).map(|c| c.len_utf8()).sum::<usize>();

	let word = &remaining[..word_len];

	let uppercase_word;
	let lookup_word = if word.chars().all(|c| c.is_uppercase()) {
		word
	} else {
		uppercase_word = word.to_uppercase();
		&uppercase_word
	};

	if let Some(&keyword) = KEYWORD_MAP.get(lookup_word) {
		let next_char = cursor.peek_ahead(word.chars().count());
		if next_char.is_none_or(|ch| !is_identifier_char(ch) && ch != '.' && ch != ':') {
			for _ in 0..word.chars().count() {
				cursor.consume();
			}
			return Some(Token {
				kind: TokenKind::Keyword(keyword),
				span: cursor.make_span(start_pos, start_line, start_column),
			});
		}
	}

	None
}

pub fn is_keyword(word: &str) -> bool {
	KEYWORD_MAP.contains_key(word.to_uppercase().as_str())
}

#[cfg(test)]
pub mod tests;
