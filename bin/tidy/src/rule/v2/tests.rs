// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines(text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new("crates/store/src/scan/mod.rs"), text).unwrap();
	found.iter().filter(|breach| breach.rule == "V2").map(|breach| breach.line).collect()
}

#[test]
fn every_qualifier_at_the_start_of_a_name_breaks_v2() {
	// The list is the rule, so a qualifier dropped from it would pass in silence.
	for qualifier in ["max", "min", "default"] {
		assert_eq!(lines(&format!("fn run() {{\n\tlet {qualifier}_rows = read();\n}}")), [2], "{qualifier}");
	}
}

#[test]
fn a_leading_qualifier_breaks_v2_on_every_kind_the_guide_lists() {
	// The guide lists constants, variables, fields, arguments and functions, so none of them may hide it.
	assert_eq!(lines("const MAX_BATCH_ROWS: usize = 1;"), [1]);
	assert_eq!(lines("static DEFAULT_BATCH_ROWS: usize = 1;"), [1]);
	assert_eq!(lines("struct FlushConfig {\n\tmax_batch_rows: usize,\n}"), [2]);
	assert_eq!(lines("fn run(first: usize,\n\tmin_rows: usize) {}"), [2]);
	assert_eq!(lines("fn default_rows() -> usize { 0 }"), [1]);
	assert_eq!(lines("impl Store {\n\tconst MAX_ROWS: usize = 1;\n}"), [2]);
}

#[test]
fn a_qualifier_at_the_end_or_in_the_middle_passes_v2() {
	// The end is the required place, so flagging it there would reject the form the guide asks for.
	assert!(lines("const BATCH_ROWS_MAX: usize = 1; const BATCH_ROWS_MIN: usize = 1;").is_empty());
	assert!(lines("struct FlushConfig { batch_rows_default: usize, rows_max_seen: usize }").is_empty());
}

#[test]
fn a_qualifier_alone_passes_v2() {
	// A one-word name has no thing to put first, so flagging it would leave no legal name for the value.
	assert!(lines("fn run() { let max = 1; let min = 1; let default = 1; }").is_empty());
	assert!(lines("fn max() -> usize { 0 }").is_empty());
}

#[test]
fn a_longer_word_that_starts_like_a_qualifier_passes_v2() {
	// Only whole words are qualifiers, otherwise minute, maximal and defaults would all be flagged.
	assert!(lines("fn run() { let minute_hand = 1; let maximal_set = 1; let defaults_seen = 1; }").is_empty());
}

#[test]
fn a_type_a_variant_and_a_module_are_not_judged_by_v2() {
	// The guide lists values and functions only, so a type or module name must never be flagged.
	assert!(lines("struct DefaultPolicy; enum Failure { MaxExceeded } mod default_policy {}").is_empty());
	assert!(lines("fn run<const MAX_ROWS: usize>() {}").is_empty());
}

#[test]
fn a_call_and_a_trait_method_with_a_leading_qualifier_pass_v2() {
	// A name owned by another crate or trait cannot be renamed here, so only our own declarations are judged.
	assert!(lines("fn run(rows: Rows) { rows.iter().max_by_key(first); rows.min_len; }").is_empty());
	assert!(lines("impl Limits for Store { fn max_rows(&self) -> usize { 0 } }").is_empty());
}
