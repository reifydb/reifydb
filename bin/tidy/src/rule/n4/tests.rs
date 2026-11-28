// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines(text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new("crates/store/src/scan/mod.rs"), text).unwrap();
	found.iter().filter(|breach| breach.rule == "N4").map(|breach| breach.line).collect()
}

#[test]
fn the_two_unused_verbs_break_n4() {
	// The guide retires both, so either must be flagged whatever the function returns.
	assert_eq!(lines("fn lookup_row(key: Key) -> Option<Row> {}"), [1]);
	assert_eq!(lines("fn fetch_row(key: Key) -> Result<Row> {}"), [1]);
	assert_eq!(lines("fn lookup(key: Key) -> Row {}"), [1]);
	assert_eq!(lines("impl Store { fn fetch(&self) {} }"), [1]);
	assert!(lines("fn fetching_rows() {}").is_empty());
}

#[test]
fn a_find_must_return_an_option_at_the_top() {
	// The verb promises a value that may be absent in memory, so a Result around it is a read and not a find.
	assert!(lines("fn find_row(key: Key) -> Option<Row> {}").is_empty());
	assert!(lines("fn find(key: Key) -> Option<Row> {}").is_empty());
	assert_eq!(lines("fn find_row(key: Key) -> Row {}"), [1]);
	assert_eq!(lines("fn find_row(key: Key) -> Result<Row> {}"), [1]);
	assert_eq!(lines("fn find_row(key: Key) -> Result<Option<Row>> {}"), [1]);
	assert_eq!(lines("fn find_row(key: Key) {}"), [1]);
}

#[test]
fn a_get_must_not_return_an_option_at_the_top() {
	// The verb promises the value is there, so an Option on top is a find under the wrong name.
	assert_eq!(lines("fn get_row(key: Key) -> Option<Row> {}"), [1]);
	assert!(lines("fn get_row(key: Key) -> Row {}").is_empty());
	assert!(lines("fn get_row(key: Key) -> Result<Option<Row>> {}").is_empty());
	assert!(lines("fn get_row(key: Key) {}").is_empty());
}

#[test]
fn a_bare_get_passes_n4() {
	// It is the standard library's own shape for a keyed read, kept the same way len is.
	assert!(lines("impl Store { fn get(&self, key: Key) -> Option<Row> {} }").is_empty());
}

#[test]
fn only_functions_are_held_to_the_lookup_verbs() {
	// The guide speaks of functions, so a field or a local that starts with a verb is not a lookup.
	assert!(lines("struct Scan { find_count: usize, lookup_rows: usize }").is_empty());
	assert!(lines("fn run() { let get_all: Option<Row> = read(); let fetch_size = 1; }").is_empty());
}

#[test]
fn a_trait_impl_method_passes_n4_and_the_trait_itself_does_not() {
	// The trait owns the name, so the breach belongs to the declaration and never to each impl.
	assert!(lines("impl Store for Disk { fn lookup_row(&self) {} fn get_row(&self) -> Option<Row> {} }").is_empty());
	assert_eq!(lines("trait Store {\n\tfn lookup_row(&self);\n\tfn get_row(&self) -> Option<Row>;\n}"), [2, 3]);
}

#[test]
fn a_return_type_that_is_neither_option_nor_result_is_read_the_same_way() {
	// The rule asks only whether Option is on top, so a bool must break a find and must never break a get.
	assert_eq!(lines("fn find_row(key: Key) -> bool {}"), [1]);
	assert!(lines("fn get_ready(key: Key) -> bool {}").is_empty());
}
