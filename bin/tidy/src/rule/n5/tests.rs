// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines(text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new("crates/store/src/scan/mod.rs"), text).unwrap();
	found.iter().filter(|breach| breach.rule == "N5").map(|breach| breach.line).collect()
}

#[test]
fn the_two_unused_making_verbs_break_n5() {
	// Neither says what kind of making it is, so both must be flagged in every position a function can sit.
	assert_eq!(lines("fn make_row() -> Row {}"), [1]);
	assert_eq!(lines("fn make() -> Row {}"), [1]);
	assert_eq!(lines("fn new_row() -> Row {}"), [1]);
	assert_eq!(lines("impl Row {\n\tfn new_empty() -> Row {}\n}"), [2]);
	assert_eq!(lines("trait Rows {\n\tfn make_row(&self) -> Row;\n}"), [2]);
}

#[test]
fn the_five_making_verbs_pass_n5() {
	// These are the names the guide asks for, so the plain constructor above all must never be flagged.
	assert!(lines("impl Row { fn new() -> Row {} fn with_key(key: Key) -> Row {} fn from_bytes() -> Row {} }")
		.is_empty());
	assert!(lines("fn build_row() -> Row {}\nfn create_row() -> Row {}\nfn open() {}\nfn init() {}").is_empty());
}

#[test]
fn a_longer_word_that_starts_like_a_verb_passes_n5() {
	// Only the whole first word is the verb, otherwise newest and maker would be flagged.
	assert!(lines("fn newest_row() -> Row {}\nfn maker() {}\nfn renew_lease() {}").is_empty());
}

#[test]
fn only_functions_are_held_to_the_making_verbs() {
	// A local called new_rows makes nothing, so the verbs must never be read off values or types.
	assert!(lines("fn run() { let new_rows = read(); let make_all = true; }").is_empty());
	assert!(lines("struct NewRow { new_key: Key }").is_empty());
}

#[test]
fn a_trait_impl_method_passes_n5() {
	// The trait owns the name, so the impl cannot fix it.
	assert!(lines("impl Rows for Disk { fn make_row(&self) -> Row {} }").is_empty());
}
