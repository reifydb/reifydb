// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines(text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new("crates/store/src/scan/mod.rs"), text).unwrap();
	found.iter().filter(|breach| breach.rule == "N6").map(|breach| breach.line).collect()
}

#[test]
fn every_negating_prefix_on_a_boolean_breaks_n6() {
	// A negated name makes the reader flip it at every use, so each of the four prefixes must be caught.
	assert_eq!(lines("fn not_ready() -> bool {}"), [1]);
	assert_eq!(lines("fn no_rows() -> bool {}"), [1]);
	assert_eq!(lines("fn non_empty() -> bool {}"), [1]);
	assert_eq!(lines("fn is_not_empty() -> bool {}"), [1]);
	assert_eq!(lines("fn is_not() -> bool {}"), [1]);
}

#[test]
fn a_positive_boolean_passes_n6() {
	// The positive case is what the guide asks for, and a word that only starts like a prefix is no prefix.
	assert!(lines("fn is_ready() -> bool {}\nfn has_rows() -> bool {}\nfn notes_due() -> bool {}").is_empty());
	assert!(lines("fn node_live() -> bool {}\nfn nonce_used() -> bool {}\nfn is_noted() -> bool {}").is_empty());
	assert!(lines("fn not() -> bool {}\nfn no() -> bool {}").is_empty());
}

#[test]
fn a_value_typed_bool_breaks_n6_wherever_it_is_declared() {
	// A written bool is the one place the type is certain, so every such place must be read.
	assert_eq!(lines("struct Scan {\n\tno_wait: bool,\n}"), [2]);
	assert_eq!(lines("fn run(\n\tnot_sorted: bool,\n) {}"), [2]);
	assert_eq!(lines("const NO_LIMIT: bool = true;"), [1]);
	assert_eq!(lines("static NOT_LIVE: bool = true;"), [1]);
	assert_eq!(lines("fn run() {\n\tlet not_done: bool = read();\n}"), [2]);
}

#[test]
fn a_binding_with_no_written_type_breaks_n6() {
	// Most boolean locals carry no type, so skipping them would leave the common case unchecked.
	assert_eq!(lines("fn run() {\n\tlet not_done = !done;\n}"), [2]);
	assert_eq!(lines("fn run() {\n\trows.iter().filter(|no_match| keep(no_match));\n}"), [2]);
}

#[test]
fn a_name_that_is_visibly_not_a_boolean_passes_n6() {
	// The rule is about booleans, so an error variant, a type or a typed count must never be flagged.
	assert!(lines("enum StoreError { NotFound, NoRows }").is_empty());
	assert!(lines("struct NoOp;\nmod no_op {}\ntype NonZeroId = u64;").is_empty());
	assert!(lines("fn no_op() {}\nfn not_found() -> StoreError {}").is_empty());
	assert!(lines("const NO_LIMIT: usize = 0;\nstruct Scan { no_rows: usize }").is_empty());
	assert!(lines("fn run(no_rows: usize) { let not_done: usize = 0; }").is_empty());
}

#[test]
fn a_trait_impl_method_passes_n6() {
	// The trait owns the name, so the impl cannot fix it.
	assert!(lines("impl Check for Scan { fn not_ready(&self) -> bool {} }").is_empty());
}
