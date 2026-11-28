// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines(text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new("crates/store/src/scan/mod.rs"), text).unwrap();
	found.iter().filter(|breach| breach.rule == "N7").map(|breach| breach.line).collect()
}

#[test]
fn every_short_unit_at_the_end_of_a_name_breaks_n7() {
	// The list is the rule, so a unit dropped from it would pass in silence.
	let units = [
		"ms", "us", "ns", "sec", "secs", "msec", "usec", "nsec", "millis", "micros", "nanos", "mins", "hr",
		"hrs", "kb", "mb", "gb", "kib", "mib", "gib", "pct",
	];
	for unit in units {
		assert_eq!(lines(&format!("fn run() {{\n\tlet wait_{unit} = read();\n}}")), [2], "{unit}");
	}
}

#[test]
fn a_unit_breaks_n7_on_every_kind_of_value_and_on_a_function() {
	// A unit in a name is wrong wherever a number is held or returned, so no kind of value may hide it.
	assert_eq!(lines("struct Limits {\n\ttimeout_ms: u64,\n}"), [2]);
	assert_eq!(lines("const TIMEOUT_MS: u64 = 1;"), [1]);
	assert_eq!(lines("static TIMEOUT_MS: u64 = 1;"), [1]);
	assert_eq!(lines("fn run(first: usize,\n\tsize_kb: usize) {}"), [2]);
	assert_eq!(lines("fn elapsed_ms() -> u64 { 0 }"), [1]);
}

#[test]
fn a_typed_value_with_a_unit_in_its_name_still_breaks_n7() {
	// The name is judged alone, otherwise a suffix left behind after typing the value would stay for good.
	assert_eq!(lines("struct Limits {\n\ttimeout_ms: Duration,\n}"), [2]);
}

#[test]
fn only_the_last_word_is_read_as_a_unit() {
	// A unit word earlier in a name describes the thing, so flagging it would reject names with no suffix.
	assert!(lines("fn run() { let ms_bucket = 1; let pct_column = 1; }").is_empty());
	assert!(lines("fn nanos() -> u64 { 0 }").is_empty());
	assert!(lines("fn run() { let us = 1; }").is_empty());
}

#[test]
fn a_whole_word_unit_and_a_trailing_min_pass_n7() {
	// Whole words are the allowed form and a trailing min is the allowed limit form, so both must stay free.
	assert!(lines("struct Limits { size_bytes: usize, batch_rows: usize, wait_seconds: u64 }").is_empty());
	assert!(lines("struct Limits { batch_rows_min: usize, batch_rows_max: usize }").is_empty());
	assert!(lines("fn run() { let left_b = 1; let wait_s = 1; }").is_empty());
}

#[test]
fn a_type_a_variant_and_a_module_are_not_judged_by_n7() {
	// The rule is about values with a unit, so a type or module name must never be flagged by it.
	assert!(lines("struct LatencyMs; enum Unit { PerMs } mod clock_ms {} type WaitMs = u64;").is_empty());
	assert!(lines("fn run<const SIZE_KB: usize>() {}").is_empty());
}

#[test]
fn a_digit_does_not_hide_a_unit() {
	// Numbering a name must never be the way around the list.
	assert_eq!(lines("fn run() {\n\tlet wait_ms2 = read();\n}"), [2]);
}

#[test]
fn a_use_of_a_name_with_a_unit_passes_n7() {
	// A name owned by another crate cannot be renamed here, so only declarations are judged.
	assert!(lines("fn run(clock: Clock) { clock.as_millis(); clock.timeout_ms; other::now_nanos(); }").is_empty());
}
