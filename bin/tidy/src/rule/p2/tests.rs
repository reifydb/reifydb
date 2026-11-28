// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines_at(path: &str, text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new(path), text).unwrap();
	found.iter().filter(|breach| breach.rule == "P2").map(|breach| breach.line).collect()
}

fn lines(text: &str) -> Vec<usize> {
	// A plain source path is used, otherwise a path exemption would hide a miss in the word check.
	lines_at("crates/store/src/scan/mod.rs", text)
}

#[test]
fn both_words_break_p2_in_every_kind_of_name() {
	// The rule holds for every name we write, so neither the word nor the kind may hide a breach.
	assert_eq!(lines("fn sub_null(left: Value) {}"), [1]);
	assert_eq!(lines("fn sub_nil(left: Value) {}"), [1]);
	assert_eq!(lines("struct NullSubject;"), [1]);
	assert_eq!(lines("enum Value {\n\tNil,\n}"), [2]);
	assert_eq!(lines("const NULL_ROW: usize = 1;"), [1]);
	assert_eq!(lines("fn run() {\n\tlet null_row = read();\n}"), [2]);
}

#[test]
fn both_words_break_p2_in_a_string_in_any_case() {
	// The user reads messages, so a string must be judged however the word is written in it.
	assert_eq!(lines("fn run() {\n\tfail(\"value is NULL\");\n}"), [2]);
	assert_eq!(lines("fn run() {\n\tfail(\"a null row\");\n}"), [2]);
	assert_eq!(lines("fn run() {\n\tfail(\"got nil\");\n}"), [2]);
	assert_eq!(lines("fn run() {\n\tpanic!(\"non-null expected, got {}\", value);\n}"), [2]);
}

#[test]
fn both_words_break_p2_in_a_comment() {
	// A comment teaches the reader the same wrong word, so it must be judged like a message.
	assert_eq!(lines("fn run() {\n\t// Otherwise a null row is read twice.\n\tread();\n}"), [2]);
}

#[test]
fn a_longer_word_that_holds_the_letters_passes_p2() {
	// Only the whole word names a missing value, otherwise nullable and vanilla would be flagged.
	assert!(lines("fn run() { let nullable = 1; let vanilla = 1; fail(\"nullable column\"); }").is_empty());
}

#[test]
fn a_call_on_a_raw_pointer_passes_p2() {
	// Those names belong to the standard library, so only declarations are judged.
	assert!(lines("fn run(address: *const u8) { address.is_null(); ptr::null_mut::<u8>(); }").is_empty());
}

#[test]
fn a_file_that_holds_unsafe_is_free_of_p2_in_text_but_not_in_names() {
	// Pointer talk needs the word, yet our own names around pointers must still say none.
	let text = "fn null_check(address: *const u8) {\n\t// SAFETY: the pointer is non-null here.\n\tunsafe { read(address, \"null pointer\") }\n}";
	assert_eq!(lines(text), [1]);
}

#[test]
fn a_file_without_unsafe_is_judged_in_text() {
	// The pointer exemption must hang on the keyword, otherwise every comment would be free.
	let text = "fn check(address: usize) {\n\t// The address must never be null here.\n\tread(address, \"null address\")\n}";
	assert_eq!(lines(text), [2, 3]);
}

#[test]
fn a_file_under_a_sqlite_path_is_free_of_p2() {
	// Text sent to that product uses its own word for a missing value, so flagging it could never be fixed.
	let text = "fn run() {\n\tlet null_filter = \" AND value IS NOT NULL\";\n}";
	assert!(lines_at("crates/store/src/sqlite/query.rs", text).is_empty());
	assert_eq!(lines_at("crates/store/src/memory/query.rs", text), [2, 2]);
}

#[test]
fn the_directory_of_this_rule_is_free_of_p2() {
	// The rule must hold its own words, otherwise the linter could never be clean on itself.
	let text = "const BANNED: &str = \"null\";";
	assert!(lines_at("bin/tidy/src/rule/p2/mod.rs", text).is_empty());
	assert_eq!(lines_at("bin/tidy/src/rule/p1/mod.rs", text), [1]);
}
