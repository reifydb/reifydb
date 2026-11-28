// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines(text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new("crates/store/src/scan/mod.rs"), text).unwrap();
	found.iter().filter(|breach| breach.rule == "N1").map(|breach| breach.line).collect()
}

#[test]
fn every_banned_word_breaks_n1() {
	// The list is the rule, so a word dropped from it would pass in silence.
	let banned = [
		"txn", "ctx", "col", "cols", "buf", "src", "dst", "val", "vals", "msg", "idx", "pos", "ptr", "req",
		"resp", "num", "cnt", "acc", "res", "tmp", "cfg",
	];
	for word in banned {
		assert_eq!(lines(&format!("fn run() {{\n\tlet {word} = read();\n}}")), [2], "{word}");
	}
}

#[test]
fn a_banned_word_is_found_anywhere_in_a_name_and_in_every_kind_of_name() {
	// The rule holds for every name we write, so neither the position nor the kind may hide the word.
	assert_eq!(lines("fn read_txn_rows() {}"), [1]);
	assert_eq!(lines("struct TxnState;"), [1]);
	assert_eq!(lines("struct State {\n\tactive_txn: Id,\n}"), [2]);
	assert_eq!(lines("const CTX_MAX: usize = 1;"), [1]);
	assert_eq!(lines("fn run(first: usize,\n\tctx: Context) {}"), [2]);
	assert_eq!(lines("mod txn {}"), [1]);
}

#[test]
fn a_longer_word_that_starts_like_a_banned_one_passes_n1() {
	// Only whole words are abbreviations, otherwise column, value and position would all be flagged.
	assert!(lines("fn run() { let column = 1; let value = 1; let position = 1; let result = 1; }").is_empty());
	assert!(lines("fn run() { let config = 1; let source = 1; let request = 1; let number = 1; }").is_empty());
	assert!(lines("fn run() { let len = 1; }").is_empty());
}

#[test]
fn a_digit_does_not_hide_a_banned_word() {
	// Numbering a name must never be the way around the list.
	assert_eq!(lines("fn run() {\n\tlet txn1 = begin();\n\tlet in_txn2 = begin();\n}"), [2, 3]);
}

#[test]
fn a_name_with_two_banned_words_is_one_breach() {
	// The breach is the name, so counting words would report one rename twice.
	assert_eq!(lines("fn run() {\n\tlet ctx_buf = read();\n}"), [2]);
}

#[test]
fn a_use_of_a_banned_name_passes_n1() {
	// A name owned by another crate cannot be renamed here, so only declarations are judged.
	assert!(lines("fn run(state: State) { state.ctx.buf(); other::txn(); }").is_empty());
}
