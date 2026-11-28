// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines_in(path: &str, text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new(path), text).unwrap();
	found.iter().filter(|breach| breach.rule == "V1").map(|breach| breach.line).collect()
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
fn a_number_above_two_in_source_breaks_v1() {
	// The limit must sit exactly at two, otherwise three becomes the next number nobody has to name.
	assert_eq!(lines("fn flush_due(batch: &Batch) -> bool { batch.len() > 1000 }"), [1]);
	assert_eq!(lines("fn flush_due(batch: &Batch) -> bool { batch.len() > 3 }"), [1]);
	assert!(lines("fn flush_due(batch: &Batch) -> bool { batch.len() > 2 }").is_empty());
	assert!(lines("fn flush_due(batch: &Batch) -> bool { batch.len() > 1 }").is_empty());
	assert!(lines("fn flush_due(batch: &Batch) -> bool { batch.len() > 0 }").is_empty());
}

#[test]
fn a_number_is_judged_by_its_value_and_never_by_its_spelling() {
	// A suffix, a base or a float form must never turn zero into a breach or hide sixteen behind 0x10.
	assert!(lines("fn start() -> Sum { sum(0u8, 1_u64, 0x2, 0b1, 2usize) }").is_empty());
	assert!(lines("fn start() -> Sum { sum(0.0, 1.0, 2.0, 2e0, 1f64, 0_f32) }").is_empty());
	assert_eq!(
		lines("fn start() -> Sum {\n\tsum(\n\t\t0x10,\n\t\t1_000,\n\t\t3u8,\n\t\t0b11,\n\t)\n}"),
		[3, 4, 5, 6]
	);
	assert_eq!(lines("fn start() -> Sum {\n\tsum(\n\t\t0.5,\n\t\t2.5,\n\t\t3.0,\n\t\t1e3,\n\t)\n}"), [3, 4, 5, 6]);
}

#[test]
fn a_negative_number_is_judged_by_its_digits() {
	// The sign is an operator on the number, so it must never free a value or flag minus one.
	assert!(lines("fn step() -> i64 { -1 }").is_empty());
	assert_eq!(lines("fn step() -> i64 { -3 }"), [1]);
}

#[test]
fn a_number_in_a_constant_or_a_static_passes_v1() {
	// The constant is the name the rule asks for, so flagging its value would make the fix a breach.
	assert!(lines("const ROWS_MAX: usize = 1000;").is_empty());
	assert!(lines("const SIZES: [usize; 4] = [8, 16, 32, 64];").is_empty());
	assert!(lines("impl Batch { const ROWS_MAX: usize = 1000; }").is_empty());
	assert!(lines("trait Sized { const ROWS_MAX: usize = 1000; }").is_empty());
	assert!(lines("static ROWS: AtomicUsize = AtomicUsize::new(64);").is_empty());
}

#[test]
fn an_enum_discriminant_passes_v1_and_a_field_of_its_variant_does_not() {
	// The variant names its own number, while an array length inside a variant is still an unnamed size.
	assert!(lines("enum Kind { Plain = 3, Timer = 4 }").is_empty());
	assert_eq!(lines("enum Kind {\n\tPlain = 3,\n\tTimer([u8; 16]) = 4,\n}"), [3]);
}

#[test]
fn the_named_exemption_ends_with_its_item() {
	// It must never leak past the constant, otherwise one constant frees every number below it.
	let text = "const ROWS_MAX: usize = 1000;\nstatic ROWS: usize = 64;\nenum Kind { Plain = 3 }\nfn due() -> usize {\n\t5\n}";
	assert_eq!(lines(text), [5]);
	let text = "impl Batch {\n\tconst ROWS_MAX: usize = 1000;\n\tfn due() -> usize {\n\t\t5\n\t}\n}";
	assert_eq!(lines(text), [4]);
}

#[test]
fn array_lengths_and_indexes_break_v1() {
	// Sizes and offsets are the layout numbers that two files copy, so they must never be read as free.
	assert_eq!(lines("fn header() -> [u8; 16] { read() }"), [1]);
	assert_eq!(lines("struct Header { bytes: [u8; 16] }"), [1]);
	assert_eq!(lines("fn zeroed() -> Page { Page::from([0; 4096]) }"), [1]);
	assert_eq!(lines("fn kind(bytes: &[u8]) -> u8 { bytes[4] }"), [1]);
	assert!(lines("fn kind(bytes: &[u8]) -> u8 { bytes[1] }").is_empty());
}

#[test]
fn a_tuple_field_is_not_a_number() {
	// A field position is a name, so reading it as a number would flag every tuple with four fields.
	assert!(lines("fn last(row: &Wide) -> u8 { row.3 }").is_empty());
}

#[test]
fn a_number_in_a_pattern_breaks_v1() {
	// A match arm is where wire tags hide, so a pattern must be read like any other number.
	assert_eq!(
		lines(
			"fn kind(tag: u8) -> Kind {\n\tmatch tag {\n\t\t7 => Kind::Timer,\n\t\t_ => Kind::Plain,\n\t}\n}"
		),
		[3]
	);
}

#[test]
fn a_number_in_a_test_file_passes_v1() {
	// The guide frees tests, where the number is the case itself, so the place alone must switch it off.
	assert!(test_lines("fn flush_due(batch: &Batch) -> bool { batch.len() > 1000 }").is_empty());
}

#[test]
fn a_test_still_inside_a_source_file_is_not_exempt() {
	// A test file is told by its place only, otherwise an attribute becomes the way to switch the rule off.
	let text = "#[cfg(test)]\nmod tests {\n\t#[test]\n\tfn counts() {\n\t\tcheck(5);\n\t}\n}";
	assert_eq!(lines(text), [5]);
}

#[test]
fn every_number_is_named_on_its_own() {
	// One breach per line would hide how many constants a line needs.
	assert_eq!(lines("fn window() -> Range<usize> {\n\t16..4096\n}"), [2, 2]);
}
