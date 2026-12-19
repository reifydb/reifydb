// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;
use crate::token::tokenize;

#[test]
fn test_desc() {
	let shared_source: Arc<str> = Arc::from("desc");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert_eq!(tokens.as_slice().len(), 1);
	assert_eq!(tokens.as_slice()[0].kind, TokenKind::Keyword(Keyword::Desc));
}

fn check_keyword(keyword: Keyword, repr: &str) {
	for mode in [false, true] {
		let input_str = if mode {
			format!("{repr} rest")
		} else {
			format!("{} rest", repr.to_lowercase())
		};

		let shared_source: Arc<str> = Arc::from(&*input_str);
		let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
		assert!(tokens.as_slice().len() >= 2);
		assert_eq!(
			TokenKind::Keyword(keyword),
			tokens.as_slice()[0].kind,
			"type mismatch for keyword: {}",
			repr
		);
		assert_eq!(tokens.text(&tokens.as_slice()[0]).to_lowercase(), repr.to_lowercase());
		assert_eq!(tokens.as_slice()[0].span.column, 1);
		assert_eq!(tokens.as_slice()[0].span.line, 1);
	}
}

macro_rules! generate_keyword_tests {
        ($($name:ident => ($variant:ident, $repr:literal)),* $(,)?) => {
            $(
                #[test]
                fn $name() {
                    check_keyword(Keyword::$variant, $repr);
                }
            )*
        };
    }

generate_keyword_tests! {
test_keyword_map => (Map, "MAP"),
test_keyword_apply => (Apply, "APPLY"),
test_keyword_by => (By, "BY"),
test_keyword_from => (From, "FROM"),
test_keyword_aggregate => (Aggregate, "AGGREGATE"),
test_keyword_sort => (Sort, "SORT"),
test_keyword_take => (Take, "TAKE"),
test_keyword_insert => (Insert, "INSERT"),
test_keyword_update => (Update, "UPDATE"),
test_keyword_set => (Set, "SET"),
test_keyword_delete => (Delete, "DELETE"),
test_keyword_left => (Left, "LEFT"),
test_keyword_inner => (Inner, "INNER"),
test_keyword_natural => (Natural, "NATURAL"),
test_keyword_join => (Join, "JOIN"),
test_keyword_lookup => (Lookup, "LOOKUP"),
test_keyword_on => (On, "ON"),
test_keyword_using => (Using, "USING"),
test_keyword_let => (Let, "LET"),
test_keyword_if => (If, "IF"),
test_keyword_else => (Else, "ELSE"),
test_keyword_loop => (Loop, "LOOP"),
test_keyword_while => (While, "WHILE"),
test_keyword_break => (Break, "BREAK"),
test_keyword_continue => (Continue, "CONTINUE"),
test_keyword_return => (Return, "RETURN"),
test_keyword_udf => (Udf, "UDF"),
test_keyword_call => (Call, "CALL"),
test_keyword_describe => (Describe, "DESCRIBE"),
test_keyword_create => (Create, "CREATE"),
test_keyword_drop => (Drop, "DROP"),
test_keyword_in => (In, "IN"),
test_keyword_between => (Between, "BETWEEN"),
test_keyword_with => (With, "WITH"),
test_keyword_is_in => (Filter, "FILTER"),
test_keyword_gate => (Gate, "GATE"),
test_keyword_window => (Window, "WINDOW"),
test_keyword_namespace => (Namespace, "NAMESPACE"),
test_keyword_series => (Series, "SERIES"),
test_keyword_subscription => (Subscription, "SUBSCRIPTION"),
test_keyword_ephemeral => (Ephemeral, "EPHEMERAL"),
test_keyword_durable => (Durable, "DURABLE"),
test_keyword_table => (Table, "TABLE"),
test_keyword_ringbuffer => (Ringbuffer, "RINGBUFFER"),
test_keyword_queue => (Queue, "QUEUE"),
test_keyword_column => (Column, "COLUMN"),
test_keyword_policy => (Policy, "POLICY"),
test_keyword_property => (Property, "PROPERTY"),
test_keyword_view => (View, "VIEW"),
test_keyword_deferred => (Deferred, "DEFERRED"),
test_keyword_transactional => (Transactional, "TRANSACTIONAL"),
test_keyword_cast => (Cast, "CAST"),
test_keyword_index => (Index, "INDEX"),
test_keyword_unique => (Unique, "UNIQUE"),
test_keyword_primary => (Primary, "PRIMARY"),
test_keyword_key => (Key, "KEY"),
test_keyword_asc => (Asc, "ASC"),
test_keyword_desc => (Desc, "DESC"),
test_keyword_sequence => (Sequence, "SEQUENCE"),
test_keyword_alter => (Alter, "ALTER"),
test_keyword_value => (Value, "VALUE"),
test_keyword_exists => (Exists, "EXISTS"),
test_keyword_replace => (Replace, "REPLACE"),
test_keyword_cascade => (Cascade, "CASCADE"),
test_keyword_restrict => (Restrict, "RESTRICT"),
test_keyword_to => (To, "TO"),
test_keyword_rename => (Rename, "RENAME"),
test_keyword_rownum => (Rownum, "ROWNUM"),
test_keyword_dictionary => (Dictionary, "DICTIONARY"),
test_keyword_for => (For, "FOR"),
test_keyword_output => (Output, "OUTPUT"),
test_keyword_append => (Append, "APPEND"),
test_keyword_assert => (Assert, "ASSERT"),
test_keyword_patch => (Patch, "PATCH"),
test_keyword_enum => (Enum, "ENUM"),
test_keyword_match => (Match, "MATCH"),
test_keyword_procedure => (Procedure, "PROCEDURE"),
test_keyword_user => (User, "USER"),
test_keyword_service => (Service, "SERVICE"),
test_keyword_role => (Role, "ROLE"),
test_keyword_grant => (Grant, "GRANT"),
test_keyword_revoke => (Revoke, "REVOKE"),
test_keyword_require => (Require, "REQUIRE"),
test_keyword_enable => (Enable, "ENABLE"),
test_keyword_disable => (Disable, "DISABLE"),
test_keyword_function => (Function, "FUNCTION"),
test_keyword_session => (Session, "SESSION"),
test_keyword_feature => (Feature, "FEATURE"),
test_keyword_attribute => (Attribute, "ATTRIBUTE"),
test_keyword_authentication => (Authentication, "AUTHENTICATION"),
test_keyword_contains => (Contains, "CONTAINS"),
test_keyword_test => (Test, "TEST"),
test_keyword_tests => (Tests, "TESTS"),
test_keyword_run => (Run, "RUN"),
test_keyword_source => (Source, "SOURCE"),
test_keyword_sink => (Sink, "SINK"),
test_keyword_relationship => (Relationship, "RELATIONSHIP"),
test_keyword_references => (References, "REFERENCES"),
test_keyword_through => (Through, "THROUGH"),
}

fn check_no_keyword(repr: &str) {
	let test_cases = vec![
		format!("{repr}_something_else"),
		format!("{repr}SomethingElse"),
		format!("{repr}123"),
		format!("_{repr}"),
	];

	for input_str in test_cases {
		let input = format!("{input_str} rest");
		let shared_source: Arc<str> = Arc::from(&*input);
		let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
		assert!(!tokens.as_slice().is_empty());
		assert_eq!(
			tokens.as_slice()[0].kind,
			TokenKind::Identifier,
			"Input '{}' should produce an identifier, not a keyword",
			input_str
		);
		assert_eq!(tokens.text(&tokens.as_slice()[0]), &input_str);
	}

	let input = format!("{repr} rest");
	let shared_source: Arc<str> = Arc::from(&*input);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	assert!(tokens.as_slice().len() >= 2);
	assert!(
		matches!(tokens.as_slice()[0].kind, TokenKind::Keyword(_)),
		"Input '{}' should be parsed as a keyword in case-insensitive mode",
		repr
	);
}

macro_rules! generate_not_keyword_tests {
        ($($name:ident => ($repr:literal)),* $(,)?) => {
            $(
                #[test]
                fn $name() {
                    check_no_keyword($repr);
                }
            )*
        };
    }

generate_not_keyword_tests! {
test_not_keyword_map => ( "map"),
test_not_keyword_apply => ( "apply"),
test_not_keyword_by => ( "by"),
test_not_keyword_from => ( "from"),
test_not_keyword_aggregate => ( "aggregate"),
test_not_keyword_sort => ( "sort"),
test_not_keyword_take => ( "take"),
test_not_keyword_insert => ( "insert"),
test_not_keyword_update => ( "update"),
test_not_keyword_set => ( "set"),
test_not_keyword_delete => ( "delete"),
test_not_keyword_left => ( "left"),
test_not_keyword_inner => ( "inner"),
test_not_keyword_natural => ( "natural"),
test_not_keyword_join => ( "join"),
test_not_keyword_lookup => ( "lookup"),
test_not_keyword_on => ( "on"),
test_not_keyword_using => ( "using"),
test_not_keyword_let => ( "let"),
test_not_keyword_if => ( "if"),
test_not_keyword_else => ( "else"),
test_not_keyword_loop => ( "loop"),
test_not_keyword_while => ( "while"),
test_not_keyword_break => ( "break"),
test_not_keyword_continue => ( "continue"),
test_not_keyword_return => ( "return"),
test_not_keyword_udf => ( "udf"),
test_not_keyword_call => ( "call"),
test_not_keyword_describe => ( "describe"),
test_not_keyword_create => ( "create"),
test_not_keyword_drop => ( "drop"),
test_not_keyword_in => ( "in"),
test_not_keyword_between => ( "between"),
test_not_keyword_with => ( "with"),
test_not_keyword_filter => ( "filter"),
test_not_keyword_window => ( "window"),
test_not_keyword_namespace => ( "namespace"),
test_not_keyword_series => ( "series"),
test_not_keyword_subscription => ( "subscription"),
test_not_keyword_table => ( "table"),
test_not_keyword_ringbuffer => ( "ringbuffer"),
test_not_keyword_column => ( "column"),
test_not_keyword_policy => ( "policy"),
test_not_keyword_view => ( "view"),
test_not_keyword_deferred => ( "deferred"),
test_not_keyword_transactional => ( "transactional"),
test_not_keyword_cast => ( "cast"),
test_not_keyword_index => ("index"),
test_not_keyword_unique => ( "unique"),
test_not_keyword_primary => ("primary"),
test_not_keyword_key => ("key"),
test_not_keyword_asc => ("asc"),
test_not_keyword_desc => ( "desc"),
test_not_keyword_sequence => ( "sequence"),
test_not_keyword_alter => ( "alter"),
test_not_keyword_value => ( "value"),
test_not_keyword_exists => ( "exists"),
test_not_keyword_replace => ( "replace"),
test_not_keyword_cascade => ( "cascade"),
test_not_keyword_restrict => ( "restrict"),
test_not_keyword_to => ( "to"),
test_not_keyword_rename => ( "rename"),
test_not_keyword_rownum => ( "rownum"),
test_not_keyword_dictionary => ( "dictionary"),
test_not_keyword_for => ( "for"),
test_not_keyword_output => ( "output"),
test_not_keyword_append => ( "append"),
test_not_keyword_assert => ( "assert"),
test_not_keyword_patch => ( "patch"),
test_not_keyword_enum => ( "enum"),
test_not_keyword_match => ( "match"),
test_not_keyword_procedure => ( "procedure"),
test_not_keyword_user => ( "user"),
test_not_keyword_service => ( "service"),
test_not_keyword_role => ( "role"),
test_not_keyword_grant => ( "grant"),
test_not_keyword_revoke => ( "revoke"),
test_not_keyword_require => ( "require"),
test_not_keyword_enable => ( "enable"),
test_not_keyword_disable => ( "disable"),
test_not_keyword_function => ( "function"),
test_not_keyword_session => ( "session"),
test_not_keyword_feature => ( "feature"),
test_not_keyword_attribute => ( "attribute"),
test_not_keyword_authentication => ( "authentication"),
test_not_keyword_contains => ( "contains"),
test_not_keyword_test => ( "test"),
test_not_keyword_tests => ( "tests"),
test_not_keyword_run => ( "run"),
test_not_keyword_source => ( "source"),
test_not_keyword_sink => ( "sink"),
test_not_keyword_relationship => ( "relationship"),
test_not_keyword_references => ( "references"),
test_not_keyword_through => ( "through"),
}

#[test]
fn test_is_keyword() {
	assert!(is_keyword("attribute"));
	assert!(is_keyword("ATTRIBUTE"));
	assert!(is_keyword("user"));
	assert!(!is_keyword("org_id"));
}

#[test]
fn test_select_is_not_keyword() {
	for input in ["SELECT rest", "select rest"] {
		let shared_source: Arc<str> = Arc::from(input);
		let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
		assert!(tokens.as_slice().len() >= 2);
		assert_eq!(
			tokens.as_slice()[0].kind,
			TokenKind::Identifier,
			"Input '{}' should produce an identifier, not a keyword",
			input
		);
	}
}
