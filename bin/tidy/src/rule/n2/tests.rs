// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines(text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new("crates/store/src/scan/mod.rs"), text).unwrap();
	found.iter().filter(|breach| breach.rule == "N2").map(|breach| breach.line).collect()
}

#[test]
fn a_one_letter_name_breaks_n2() {
	// The rule holds for every kind of name, so a letter must be found wherever a name is declared.
	assert_eq!(lines("fn run() {\n\tlet v = read();\n}"), [2]);
	assert_eq!(lines("fn run(n: usize) {}"), [1]);
	assert_eq!(lines("fn f() {}"), [1]);
	assert_eq!(lines("struct Point {\n\tx: f64,\n}"), [2]);
	assert_eq!(lines("fn run() {\n\trows.iter().map(|r| r.key);\n}"), [2]);
	assert_eq!(lines("fn run() {\n\tfor r in rows {}\n}"), [2]);
	assert!(lines("fn run() { let id = read(); }").is_empty());
}

#[test]
fn an_underscore_or_a_digit_does_not_hide_a_letter() {
	// Both are the cheapest way around the rule, so the letter under them must still be counted.
	assert_eq!(lines("fn run() {\n\tlet _e = read();\n\tlet r2 = read();\n\tlet a_1 = read();\n}"), [2, 3, 4]);
	assert!(lines("fn run() { let x86_64 = read(); let _ = read(); }").is_empty());
}

#[test]
fn a_generic_parameter_passes_n2() {
	// The guide frees generic parameters, and a const one is a generic parameter like any other.
	assert!(lines("fn read<T>(source: T) {}").is_empty());
	assert!(lines("struct Page<const N: usize>;").is_empty());
}

#[test]
fn a_loop_index_passes_n2_and_the_item_beside_it_does_not() {
	// Only the index is free, so the other half of the same pattern must still be named in full.
	assert!(lines("fn run() { for i in 0..rows.len() {} }").is_empty());
	assert!(lines("fn run() { for i in (0..rows.len()).rev() {} }").is_empty());
	assert!(lines("fn run() { for (i, row) in rows.iter().enumerate() {} }").is_empty());
	assert!(lines("fn run() { rows.iter().enumerate().map(|(i, row)| i); }").is_empty());
	assert_eq!(lines("fn run() {\n\tfor (i, r) in rows.iter().enumerate() {}\n}"), [2]);
}

#[test]
fn every_one_letter_name_is_its_own_breach() {
	// One breach per line would hide how many names a line has to change.
	assert_eq!(lines("fn run() {\n\tlet (a, b) = read();\n}"), [2, 2]);
}

#[test]
fn a_module_named_by_a_letter_and_digits_passes_n2() {
	// A module carries the name of its thing, so a number type or a rule id must never be cut down to a letter.
	assert!(lines("mod f32 {}\nmod c1;\nmod u8;").is_empty());
	assert_eq!(lines("mod x {}\nmod _y {}"), [1, 2]);
	assert_eq!(lines("mod store {\n\tfn f32() {}\n\tstruct A1;\n}"), [2, 3]);
}
