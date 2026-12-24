// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::lines_of;

fn lines_at(path: &str, text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	lines_of(path, text, "P2")
}

fn lines(text: &str) -> Vec<usize> {
	// A plain source path is used, otherwise a path exemption would hide a miss in the word check.
	lines_at("crates/engine/src/scan/mod.rs", text)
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
fn a_file_without_unsafe_is_judged_in_text() {
	// The pointer exemption must hang on the keyword, otherwise every comment would be free.
	let text = "fn check(address: usize) {\n\t// The address must never be null here.\n\tread(address, \"null address\")\n}";
	assert_eq!(lines(text), [2, 3]);
}

#[test]
fn the_directory_of_this_rule_is_free_of_p2() {
	// The rule must hold its own words, otherwise the linter could never be clean on itself.
	let text = "const BANNED: &str = \"null\";";
	assert!(lines_at("bin/tidy/src/rule/p2/mod.rs", text).is_empty());
	assert_eq!(lines_at("bin/tidy/src/rule/p1/mod.rs", text), [1]);
}

#[test]
fn a_file_in_a_free_crate_is_free_of_p2() {
	// Arrow, the C ABI and pointers live there and have their own null, so flagging them could never be fixed.
	let text = "fn append_null() {\n\t// Sets the null bit.\n}";
	assert!(lines_at("crates/model/src/value/column/builder.rs", text).is_empty());
	assert!(lines_at("crates/store-multi/src/tier/mod.rs", text).is_empty());
	assert_eq!(lines_at("crates/store-other/src/tier/mod.rs", text), [1, 2]);
}

#[test]
fn a_free_path_inside_a_judged_crate_is_free_of_p2_and_its_sibling_is_not() {
	// A format module of a high-level crate keeps its word, otherwise the whole crate would have to be freed.
	let text = "fn run() {\n\tlet null_text = \"null\";\n}";
	assert!(lines_at("crates/routine/src/function/json/pretty.rs", text).is_empty());
	assert_eq!(lines_at("crates/routine/src/function/text/pretty.rs", text), [2, 2]);
}

#[test]
fn a_judged_path_inside_a_free_crate_is_judged_by_p2() {
	// Catalog config is an RQL concept, so a free crate must not hide it.
	let text = "fn default_is_typed_null() {}";
	assert_eq!(lines_at("crates/model/src/interface/catalog/config.rs", text), [1]);
	assert!(lines_at("crates/model/src/interface/store/config.rs", text).is_empty());
}

#[test]
fn a_file_in_no_list_is_judged_by_p2() {
	// A new crate must be judged until it is freed, otherwise it would slip past the rule unseen.
	assert_eq!(lines_at("crates/brand-new/src/lib.rs", "fn sub_null() {}"), [1]);
	assert_eq!(lines_at("bin/dev/src/main.rs", "fn sub_null() {}"), [1]);
}
