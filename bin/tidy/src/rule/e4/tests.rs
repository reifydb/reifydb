// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines_in(path: &str, text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new(path), text).unwrap();
	found.iter().filter(|breach| breach.rule == "E4").map(|breach| breach.line).collect()
}

fn lines(text: &str) -> Vec<usize> {
	// A source path is the default, since that is where every one of these rules is at its strictest.
	lines_in("crates/store/src/scan/mod.rs", text)
}

fn test_lines(text: &str) -> Vec<usize> {
	// The path alone makes it a test file, so the same text must be judged by its place and nothing else.
	lines_in("crates/store/src/scan/tests.rs", text)
}

#[test]
fn an_unwrap_in_a_source_file_breaks_e4() {
	// A bare unwrap that fires tells a line number and no reason, so none may pass in source.
	assert_eq!(lines("fn last_page(pages: &Pages) -> &Page { pages.last().unwrap() }"), [1]);
	assert_eq!(lines("impl Store { fn last_page(&self) -> &Page { self.pages.last().unwrap() } }"), [1]);
}

#[test]
fn an_unwrap_in_a_test_file_passes_e4() {
	// The guide frees tests, where a panic is the failure report, so the place alone must switch the rule off.
	assert!(test_lines("fn last_page(pages: &Pages) -> &Page { pages.last().unwrap() }").is_empty());
}

#[test]
fn a_test_still_inside_a_source_file_is_not_exempt() {
	// A test file is told by its place only, otherwise an attribute becomes the way to switch the rule off.
	let text = "#[cfg(test)]\nmod tests {\n\t#[test]\n\tfn reads() {\n\t\tread().unwrap();\n\t}\n}";
	assert_eq!(lines(text), [5]);
}

#[test]
fn the_other_unwrap_and_expect_calls_pass_e4() {
	// The guide names unwrap alone, and a fallback or a stated reason is exactly what it asks for instead.
	assert!(lines("fn error(read: Read) -> StoreError { read.unwrap_err() }").is_empty());
	assert!(lines("fn count(read: Read) -> usize { read.unwrap_or(0) }").is_empty());
	assert!(lines("fn count(read: Read) -> usize { read.unwrap_or_default() }").is_empty());
	assert!(lines("fn count(read: Read) -> usize { read.unwrap_or_else(|_| 0) }").is_empty());
	assert!(lines("fn last_page(pages: &Pages) -> &Page { pages.last().expect(\"one page\") }").is_empty());
}

#[test]
fn a_call_named_unwrap_that_takes_an_argument_passes_e4() {
	// The panicking unwrap takes nothing, so a method of ours with an argument is another function.
	assert!(lines("fn open(frame: &Frame, key: &Key) -> Row { frame.unwrap(key) }").is_empty());
}

#[test]
fn every_unwrap_is_named_in_order_of_its_line() {
	// A chain holds one breach per call, and the report must point at each call, not at the statement.
	let text = "fn page(store: &Store) -> Page {\n\tlet pages = store.pages().unwrap();\n\tpages\n\t\t.first()\n\t\t.unwrap()\n\t\t.read()\n\t\t.unwrap()\n}";
	assert_eq!(lines(text), [2, 5, 7]);
}

#[test]
fn an_unwrap_inside_a_closure_or_an_argument_breaks_e4() {
	// Nesting must never hide a call, otherwise wrapping it in a closure is the way around the rule.
	assert_eq!(
		lines("fn pages(store: &Store) -> Vec<Page> { store.ids().map(|id| read(id).unwrap()).collect() }"),
		[1]
	);
	assert_eq!(lines("fn page(store: &Store) -> Page { decode(store.first().unwrap()) }"), [1]);
}
