// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines_in(path: &str, text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new(path), text).unwrap();
	found.iter().filter(|breach| breach.rule == "D4").map(|breach| breach.line).collect()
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
fn a_cast_to_any_integer_type_breaks_d4() {
	// Every integer target can cut a value off, so leaving one name out of the list opens a silent hole.
	for target in ["u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize"] {
		let text = format!("fn slot(position: Wide) -> Slot {{ wrap(position as {target}) }}");
		assert_eq!(lines(&text), [1], "{target}");
	}
}

#[test]
fn a_cast_to_a_float_or_another_type_passes_d4() {
	// The guide frees integer to float, and a pointer or alias target is never an integer by its name.
	assert!(lines("fn ratio(hits: u64) -> f64 { hits as f64 }").is_empty());
	assert!(lines("fn ratio(hits: u64) -> f32 { hits as f32 }").is_empty());
	assert!(lines("fn base(row: &Row) -> *const Row { row as *const Row }").is_empty());
	assert!(lines("fn slot(position: u64) -> Slot { position as Slot }").is_empty());
}

#[test]
fn a_cast_in_a_constant_passes_d4() {
	// There from and try_from cannot be called, so a flag would name a breach that no edit can fix.
	assert!(lines("const MASK: u64 = FLAGS as u64;").is_empty());
	assert!(lines("impl Page { const MASK: u64 = FLAGS as u64; }").is_empty());
	assert!(lines("trait Paged { const MASK: u64 = FLAGS as u64; }").is_empty());
}

#[test]
fn a_cast_in_a_const_function_passes_d4() {
	// A const function has the same limit as a constant, whether it is free, a method or a trait default.
	assert!(lines("const fn widen(slot: u32) -> u64 { slot as u64 }").is_empty());
	assert!(lines("impl Page { const fn widen(slot: u32) -> u64 { slot as u64 } }").is_empty());
	assert!(lines("trait Paged { const fn widen(slot: u32) -> u64 { slot as u64 } }").is_empty());
}

#[test]
fn the_const_exemption_ends_with_its_item() {
	// The exemption must never leak past the constant, otherwise one constant frees the rest of the file.
	let text = "const MASK: u64 = FLAGS as u64;\nfn slot(position: u64) -> u32 {\n\tposition as u32\n}";
	assert_eq!(lines(text), [3]);
	let text =
		"const fn widen(slot: u32) -> u64 { slot as u64 }\nfn slot(position: u64) -> u32 { position as u32 }";
	assert_eq!(lines(text), [2]);
	let text = "impl Page {\n\tconst fn widen(slot: u32) -> u64 { slot as u64 }\n\tfn slot(at: u64) -> u32 { at as u32 }\n}";
	assert_eq!(lines(text), [3]);
}

#[test]
fn a_plain_function_inside_a_const_function_is_not_exempt() {
	// The inner function runs at run time and can call try_from, so it must never inherit the exemption.
	let text = "const fn outer() -> u64 {\n\tfn slot(position: u64) -> u32 {\n\t\tposition as u32\n\t}\n\t0\n}";
	assert_eq!(lines(text), [3]);
}

#[test]
fn d4_holds_in_a_test_file() {
	// The guide frees tests for unwrap and numbers only, so a cut-off value in a test must still be named.
	assert_eq!(test_lines("fn slot(position: u64) -> u32 { position as u32 }"), [1]);
}

#[test]
fn every_cast_is_named_on_its_own_line() {
	// One breach per file or per line would hide how many conversions have to be rewritten.
	let text = "fn slot(first: u64, second: u64) -> u32 {\n\tlet low = first as u32;\n\tlow + (second as u8 as u32)\n}";
	assert_eq!(lines(text), [2, 3, 3]);
}

#[test]
fn the_const_exemption_does_not_reach_a_static_after_it() {
	// A static is not a function, so nothing resets the flag for it unless every exempt item restores it.
	assert_eq!(lines("const MASK: u64 = FLAGS as u64;\nstatic BASE: u64 = START as u64;"), [2]);
	assert_eq!(lines("const fn widen(slot: u32) -> u64 { slot as u64 }\nstatic BASE: u64 = START as u64;"), [2]);
	let text =
		"impl Page {\n\tconst fn widen(slot: u32) -> u64 { slot as u64 }\n}\nstatic BASE: u64 = START as u64;";
	assert_eq!(lines(text), [4]);
	let text = "trait Paged {\n\tconst fn widen(slot: u32) -> u64 { slot as u64 }\n}\nstatic BASE: u64 = START as u64;";
	assert_eq!(lines(text), [4]);
}

#[test]
fn a_plain_method_inside_a_const_function_is_not_exempt() {
	// A method of a type declared in a const body runs at run time, so it must reset the flag like a function.
	let text = "const fn outer() -> u64 {\n\timpl Page {\n\t\tfn slot(at: u64) -> u32 {\n\t\t\tat as u32\n\t\t}\n\t}\n\t0\n}";
	assert_eq!(lines(text), [4]);
	let text = "const fn outer() -> u64 {\n\ttrait Paged {\n\t\tfn slot(at: u64) -> u32 {\n\t\t\tat as u32\n\t\t}\n\t}\n\t0\n}";
	assert_eq!(lines(text), [4]);
}
