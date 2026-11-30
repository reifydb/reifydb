// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::lines_of;

fn lines_at(path: &str, text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	lines_of(path, text, "P1")
}

fn lines(text: &str) -> Vec<usize> {
	// A plain source path is used, otherwise a path exemption would hide a miss in the word check.
	lines_at("crates/store/src/scan/mod.rs", text)
}

#[test]
fn the_word_breaks_p1_in_every_kind_of_name() {
	// The rule holds for every name we write, so neither the position nor the kind may hide the word.
	assert_eq!(lines("fn parse_sql(text: &str) {}"), [1]);
	assert_eq!(lines("struct SqlStatement;"), [1]);
	assert_eq!(lines("enum Language {\n\tSql,\n}"), [2]);
	assert_eq!(lines("mod sql {}"), [1]);
	assert_eq!(lines("const SQL_LIMIT: usize = 1;"), [1]);
	assert_eq!(lines("fn run() {\n\tlet sql = read();\n}"), [2]);
}

#[test]
fn the_word_breaks_p1_in_a_string_in_any_case() {
	// The user reads messages, so a string must be judged however the word is written in it.
	assert_eq!(lines("fn run() {\n\tfail(\"invalid SQL statement\");\n}"), [2]);
	assert_eq!(lines("fn run() {\n\tfail(\"invalid sql\");\n}"), [2]);
	assert_eq!(lines("fn run() {\n\tfail(r#\"invalid Sql\"#);\n}"), [2]);
	assert_eq!(lines("fn run() {\n\tfail(b\"invalid sql\");\n}"), [2]);
}

#[test]
fn the_word_breaks_p1_in_a_string_inside_a_macro_call() {
	// Most messages are built by macros, so a rule blind to them would miss nearly every message.
	assert_eq!(lines("fn run() {\n\tpanic!(\"bad sql: {}\", text);\n}"), [2]);
}

#[test]
fn the_word_breaks_p1_in_a_comment_and_in_a_doc_comment() {
	// A comment teaches the reader the same wrong word, so it must be judged like a message.
	assert_eq!(lines("fn run() {\n\t// Otherwise the SQL text is read twice.\n\tread();\n}"), [2]);
	assert_eq!(lines("fn run() {}\n/// Parses SQL.\nfn parse() {}"), [2]);
}

#[test]
fn a_longer_word_that_holds_the_letters_passes_p1() {
	// Another product is named by its own word, so only the whole word may be flagged.
	assert!(lines("fn open_sqlite() { let mysql = 1; fail(\"sqlite is closed\"); }").is_empty());
}

#[test]
fn a_name_a_string_and_a_comment_on_separate_lines_are_separate_breaches() {
	// Each is its own fix, so merging them would hide work from the count.
	assert_eq!(
		lines("fn parse_sql() {\n\t// The sql text must never be empty.\n\tfail(\"bad sql\");\n}"),
		[1, 2, 3]
	);
}

#[test]
fn a_string_with_the_word_twice_is_one_breach() {
	// The breach is the string, so counting words would report one fix twice.
	assert_eq!(lines("fn run() {\n\tfail(\"sql is not SQL\");\n}"), [2]);
}

#[test]
fn a_file_under_a_sqlite_path_is_free_of_p1() {
	// Text sent to that product really is the other language, so flagging it could never be fixed.
	let text = "fn run() {\n\tlet sql = \"select sql\";\n}";
	assert!(lines_at("crates/store/src/sqlite/query.rs", text).is_empty());
	assert!(lines_at("crates/store/src/sqlite.rs", text).is_empty());
	assert_eq!(lines_at("crates/store/src/memory/query.rs", text), [2, 2]);
}

#[test]
fn the_directory_of_this_rule_is_free_of_p1() {
	// The rule must hold its own word, otherwise the linter could never be clean on itself.
	let text = "const BANNED: &str = \"sql\";";
	assert!(lines_at("bin/tidy/src/rule/p1/mod.rs", text).is_empty());
	assert_eq!(lines_at("bin/tidy/src/rule/p2/mod.rs", text), [1]);
}

#[test]
fn a_use_of_a_name_with_the_word_passes_p1() {
	// A name owned by another crate cannot be renamed here, so only declarations are judged.
	assert!(lines("fn run(driver: Driver) { driver.execute_sql(); other::sql(); }").is_empty());
}

#[test]
fn a_string_that_names_a_sql_file_passes_p1() {
	// A file name must keep its real extension, otherwise a loader test of skipped files breaks P1.
	assert!(lines("fn run() {\n\twrite(\"script.sql\");\n}").is_empty());
	assert_eq!(lines("fn run() {\n\tfail(\"script.sql is not RQL\");\n}"), [2]);
	assert_eq!(lines("fn run() {\n\t// Reads script.sql\n\tread();\n}"), [2]);
}
