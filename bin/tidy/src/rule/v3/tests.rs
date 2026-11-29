// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::{check, tests::rules};

#[test]
fn a_constant_inside_a_function_breaks_v3() {
	// A constant in a body is invisible to the next function, which then declares its own copy.
	assert_eq!(rules("fn flush_due() { const ROWS_MAX: usize = 1000; }"), ["V3"]);
	assert_eq!(rules("impl Batch { fn flush_due(&self) { const ROWS_MAX: usize = 1000; } }"), ["V3"]);
}

#[test]
fn a_constant_in_a_nested_block_or_closure_breaks_v3() {
	// Deeper nesting is still inside the function, so it must never become the place to hide one.
	assert_eq!(rules("fn flush_due() { if armed() { const ROWS_MAX: usize = 1000; } }"), ["V3"]);
	assert_eq!(rules("fn flush_due() { let check = || { const ROWS_MAX: usize = 1000; }; }"), ["V3"]);
}

#[test]
fn a_constant_at_the_top_of_the_file_passes_v3() {
	// Imports, module lines and other constants are the top, so a constant after them must never be flagged.
	let text = "extern crate alloc;\nmod scan;\nuse std::fmt;\nconst ROWS_MAX: usize = 1000;\nconst RETRIES_MAX: usize = \
	            3;\nfn flush_due() {}";
	assert!(rules(text).is_empty());
	assert!(rules("const ROWS_MAX: usize = 1000;\nuse std::fmt;\nconst RETRIES_MAX: usize = 3;").is_empty());
}

#[test]
fn a_constant_after_another_item_breaks_v3() {
	// The value must sit in one known place, so a constant below a function, a type or a static is late.
	assert_eq!(rules("fn flush_due() {}\nconst ROWS_MAX: usize = 1000;"), ["V3"]);
	assert_eq!(rules("struct Batch;\nconst ROWS_MAX: usize = 1000;"), ["V3"]);
	assert_eq!(rules("static NAME: &str = \"scan\";\nconst ROWS_MAX: usize = 1000;"), ["V3"]);
	assert_eq!(rules("mod inner {}\nconst ROWS_MAX: usize = 1000;"), ["V3"]);
}

#[test]
fn a_constant_that_belongs_to_a_type_passes_v3() {
	// The guide keeps a type's constant in its impl, so it must never be flagged as late.
	assert!(rules("struct Batch;\nimpl Batch { const HEADER_SIZE: usize = 8; }").is_empty());
	assert!(rules("struct Batch;\ntrait Sized { const HEADER_SIZE: usize; }").is_empty());
}

#[test]
fn an_inline_module_is_judged_against_its_own_top() {
	// Each module has its own top, otherwise every constant in an inline module would count as late.
	assert!(rules("fn flush_due() {}\nmod inner { use std::fmt; const ROWS_MAX: usize = 1000; fn scan() {} }")
		.is_empty());
	assert_eq!(rules("mod inner { fn scan() {} const ROWS_MAX: usize = 1000; }"), ["V3"]);
}

#[test]
fn v3_holds_in_a_test_file_and_names_every_late_constant() {
	// Constants have no test exemption, and one breach per file would hide how many must move.
	let text = "fn first() {}\nconst ROWS_MAX: usize = 1000;\nfn second() {\n\tconst RETRIES_MAX: usize = 3;\n}";
	let found = check(Path::new("crates/store/src/scan/tests.rs"), text).unwrap();
	let lines: Vec<(&str, usize)> = found.iter().map(|breach| (breach.rule, breach.line.number())).collect();
	assert_eq!(lines, [("V3", 2), ("V3", 4)]);
}
