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

static KEYWORD_MAP: LazyLock<HashMap<&'static str, Keyword>> = LazyLock::new(|| {
	let mut map = HashMap::new();
	map.insert("MAP", Keyword::Map);
	map.insert("APPLY", Keyword::Apply);
	map.insert("EXTEND", Keyword::Extend);
	map.insert("BY", Keyword::By);
	map.insert("FROM", Keyword::From);
	map.insert("AGGREGATE", Keyword::Aggregate);
	map.insert("SORT", Keyword::Sort);
	map.insert("DISTINCT", Keyword::Distinct);
	map.insert("CHANGES", Keyword::Changes);
	map.insert("TAKE", Keyword::Take);
	map.insert("LEFT", Keyword::Left);
	map.insert("INNER", Keyword::Inner);
	map.insert("NATURAL", Keyword::Natural);
	map.insert("JOIN", Keyword::Join);
	map.insert("LOOKUP", Keyword::Lookup);
	map.insert("ON", Keyword::On);
	map.insert("USING", Keyword::Using);
	map.insert("INSERT", Keyword::Insert);
	map.insert("UPDATE", Keyword::Update);
	map.insert("SET", Keyword::Set);
	map.insert("DELETE", Keyword::Delete);
	map.insert("LET", Keyword::Let);
	map.insert("IF", Keyword::If);
	map.insert("ELSE", Keyword::Else);
	map.insert("LOOP", Keyword::Loop);
	map.insert("WHILE", Keyword::While);
	map.insert("BREAK", Keyword::Break);
	map.insert("CONTINUE", Keyword::Continue);
	map.insert("RETURN", Keyword::Return);
	map.insert("UDF", Keyword::Udf);
	map.insert("CALL", Keyword::Call);
	map.insert("CAST", Keyword::Cast);
	map.insert("DESCRIBE", Keyword::Describe);
	map.insert("CREATE", Keyword::Create);
	map.insert("ALTER", Keyword::Alter);
	map.insert("DROP", Keyword::Drop);
	map.insert("FILTER", Keyword::Filter);
	map.insert("GATE", Keyword::Gate);
	map.insert("WINDOW", Keyword::Window);
	map.insert("IN", Keyword::In);
	map.insert("BETWEEN", Keyword::Between);
	map.insert("WITH", Keyword::With);
	map.insert("NAMESPACE", Keyword::Namespace);
	map.insert("SEQUENCE", Keyword::Sequence);
	map.insert("SERIES", Keyword::Series);
	map.insert("SUBSCRIPTION", Keyword::Subscription);
	map.insert("EPHEMERAL", Keyword::Ephemeral);
	map.insert("DURABLE", Keyword::Durable);
	map.insert("TABLE", Keyword::Table);
	map.insert("RINGBUFFER", Keyword::Ringbuffer);
	map.insert("QUEUE", Keyword::Queue);
	map.insert("COLUMN", Keyword::Column);
	map.insert("PARTITION", Keyword::Partition);
	map.insert("TRUNCATE", Keyword::Truncate);
	map.insert("POLICY", Keyword::Policy);
	map.insert("PROPERTY", Keyword::Property);
	map.insert("VIEW", Keyword::View);
	map.insert("DEFERRED", Keyword::Deferred);
	map.insert("TRANSACTIONAL", Keyword::Transactional);
	map.insert("INDEX", Keyword::Index);
	map.insert("UNIQUE", Keyword::Unique);
	map.insert("PRIMARY", Keyword::Primary);
	map.insert("KEY", Keyword::Key);
	map.insert("ASC", Keyword::Asc);
	map.insert("DESC", Keyword::Desc);
	map.insert("VALUE", Keyword::Value);
	map.insert("EXISTS", Keyword::Exists);
	map.insert("REPLACE", Keyword::Replace);
	map.insert("CASCADE", Keyword::Cascade);
	map.insert("RESTRICT", Keyword::Restrict);
	map.insert("TO", Keyword::To);
	map.insert("RENAME", Keyword::Rename);
	map.insert("ROWNUM", Keyword::Rownum);
	map.insert("DICTIONARY", Keyword::Dictionary);
	map.insert("FOR", Keyword::For);
	map.insert("OUTPUT", Keyword::Output);
	map.insert("APPEND", Keyword::Append);
	map.insert("ASSERT", Keyword::Assert);
	map.insert("PATCH", Keyword::Patch);
	map.insert("ENUM", Keyword::Enum);
	map.insert("MATCH", Keyword::Match);
	map.insert("PROCEDURE", Keyword::Procedure);
	map.insert("EVENT", Keyword::Event);
	map.insert("HANDLER", Keyword::Handler);
	map.insert("DISPATCH", Keyword::Dispatch);
	map.insert("TAG", Keyword::Tag);
	map.insert("TEST", Keyword::Test);
	map.insert("TESTS", Keyword::Tests);
	map.insert("RUN", Keyword::Run);
	map.insert("USER", Keyword::User);
	map.insert("SERVICE", Keyword::Service);
	map.insert("ROLE", Keyword::Role);
	map.insert("GRANT", Keyword::Grant);
	map.insert("REVOKE", Keyword::Revoke);
	map.insert("REQUIRE", Keyword::Require);
	map.insert("ENABLE", Keyword::Enable);
	map.insert("DISABLE", Keyword::Disable);
	map.insert("FUNCTION", Keyword::Function);
	map.insert("SESSION", Keyword::Session);
	map.insert("FEATURE", Keyword::Feature);
	map.insert("ADD", Keyword::Add);
	map.insert("MIGRATION", Keyword::Migration);
	map.insert("MIGRATE", Keyword::Migrate);
	map.insert("ROLLBACK", Keyword::Rollback);
	map.insert("ATTRIBUTE", Keyword::Attribute);
	map.insert("AUTHENTICATION", Keyword::Authentication);
	map.insert("CONTAINS", Keyword::Contains);
	map.insert("REMOTE", Keyword::Remote);
	map.insert("ERROR", Keyword::Error);
	map.insert("RETURNING", Keyword::Returning);
	map.insert("SOURCE", Keyword::Source);
	map.insert("SINK", Keyword::Sink);
	map.insert("BINDING", Keyword::Binding);
	map.insert("HTTP", Keyword::Http);
	map.insert("GRPC", Keyword::Grpc);
	map.insert("WS", Keyword::Ws);
	map.insert("RELATIONSHIP", Keyword::Relationship);
	map.insert("REFERENCES", Keyword::References);
	map.insert("THROUGH", Keyword::Through);
	map
});

pub fn scan_keyword<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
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
				fragment: cursor.make_fragment(start_pos, start_line, start_column),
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
