// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::{
	check,
	tests::{lines_of, rules},
};

const HEADER: &str = "// SPDX-License-Identifier: Apache-2.0\n// Copyright (c) 2026 ReifyDB\n";

fn lines(text: &str) -> Vec<usize> {
	// Only C1 lines are kept, otherwise a fixture that also breaks another rule hides what C1 reported.
	lines_of("source.rs", text, "C1")
}

#[test]
fn every_kind_of_comment_breaks_c1_in_a_source_file() {
	// The guide names line, block and doc comments, so none of the spellings may pass.
	assert_eq!(rules("// Drop expired rows.\nfn sweep() {}"), ["C1"]);
	assert_eq!(rules("fn sweep() {} // drops expired rows"), ["C1"]);
	assert_eq!(rules("/* Drop expired rows. */\nfn sweep() {}"), ["C1"]);
	assert_eq!(rules("/// Drops expired rows.\nfn sweep() {}"), ["C1"]);
	assert_eq!(rules("//! Sweeping.\nfn sweep() {}"), ["C1"]);
	assert_eq!(rules("#[doc = \"Drops expired rows.\"]\nfn sweep() {}"), ["C1"]);
}

#[test]
fn what_is_not_a_comment_passes_c1() {
	// Slashes in a literal and a doc attribute without text are code, and must never be flagged.
	assert!(rules("fn host() -> &'static str { \"http://host\" }").is_empty());
	assert!(rules("#[doc(hidden)]\nfn sweep() {}").is_empty());
}

#[test]
fn a_test_file_is_exempt_from_c1() {
	// Tests may carry comments by the guide, so C1 must stop at the file's place.
	assert!(check(Path::new("crates/store/src/scan/tests.rs"), "// A note.\nfn helper() {}").unwrap().is_empty());
	assert!(check(Path::new("crates/store/tests/scan.rs"), "/// A note.\nfn helper() {}").unwrap().is_empty());
}

#[test]
fn a_comment_in_an_inline_test_module_of_a_source_file_breaks_c1() {
	// A test is told by the file's place, so an inline module must never become a place to keep comments.
	assert_eq!(rules("#[cfg(test)]\nmod tests {\n\t// A note.\n}"), ["M2", "C1"]);
}

#[test]
fn the_license_header_passes_c1() {
	// The header is legal text every file must carry, so flagging it would break every file.
	assert!(rules(&format!("{HEADER}\nfn sweep() {{}}")).is_empty());
}

#[test]
fn an_attribution_block_passes_c1_only_when_it_holds_a_copyright_line() {
	// Attribution of derived code must stay, while the top of a file must never become room for narrative.
	let attribution = "// This file includes code from another project.\n//   Copyright (c) 2024 Someone\n";
	assert!(rules(&format!("{HEADER}\n{attribution}\nfn sweep() {{}}")).is_empty());
	assert_eq!(lines(&format!("{HEADER}\n// This module holds the sweep loop.\n\nfn sweep() {{}}")), [4]);
}

#[test]
fn a_copyright_line_after_the_first_code_breaks_c1() {
	// The exemption is for the file header only, otherwise the word Copyright becomes an opt-out marker.
	assert_eq!(lines(&format!("{HEADER}\nfn sweep() {{}}\n// Copyright (c) 2024 Someone\nfn flush() {{}}")), [5]);
}

#[test]
fn a_safety_comment_on_unsafe_passes_c1_over_several_lines() {
	// C2 demands the comment, and real safety reasoning needs more than one line.
	let text = "fn first(bytes: &[u8]) -> u8 {\n\t// SAFETY: index 0 is in bounds,\n\t// the assert above checked \
	            it.\n\tunsafe { *bytes.get_unchecked(0) }\n}";
	assert!(rules(text).is_empty());
	assert!(rules("fn first(bytes: &[u8]) -> u8 {\n\tunsafe { *bytes.get_unchecked(0) } // SAFETY: checked.\n}")
		.is_empty());
}

#[test]
fn the_safety_window_ends_two_lines_after_the_next_code_line() {
	// The window must sit exactly there, otherwise the prefix exempts comments far from any unsafe.
	let near = "fn first() {\n\t// SAFETY: checked.\n\tlet value =\n\t\tcompute(\n\t\t\tunsafe { read() });\n}";
	let far = "fn first() {\n\t// SAFETY: checked.\n\tlet value =\n\t\tcompute(\n\t\t\tinner(\n\t\t\t\tunsafe { read() }));\n}";
	assert!(lines(near).is_empty());
	assert_eq!(lines(far), [2]);
}

#[test]
fn a_safety_prefix_without_unsafe_breaks_c1() {
	// Without the tie to unsafe, the prefix would let any comment through.
	assert_eq!(rules("fn sweep() {\n\t// SAFETY: drops expired rows.\n\tdrop_rows();\n}"), ["C1"]);
}

#[test]
fn only_the_exact_safety_prefix_at_the_start_is_exempt() {
	// A comment that merely mentions safety, or starts with other words, is narrative and must be flagged.
	assert_eq!(rules("fn first() {\n\t// SAFETY checked.\n\tunsafe { read() }\n}"), ["C1"]);
	assert_eq!(rules("fn first() {\n\t// Read it.\n\t// SAFETY: checked.\n\tunsafe { read() }\n}"), ["C1"]);
	assert_eq!(rules("fn first() {\n\t/* SAFETY: checked. */\n\tunsafe { read() }\n}"), ["C1"]);
}

#[test]
fn a_safety_doc_on_an_unsafe_item_passes_c1() {
	// C2 demands the section on every unsafe fn, so C1 must never flag it.
	assert!(rules("/// # Safety\n/// `pointer` must be valid.\nunsafe fn read(pointer: *const u8) {}").is_empty());
	assert!(rules("/// # Safety\n/// The implementor upholds the layout.\nunsafe trait Wire {}").is_empty());
	assert!(rules("/// # Safety\n/// The layout is fixed.\nunsafe impl Wire for Row {}").is_empty());
	assert!(rules("impl Row { /// # Safety\n/// Valid.\nunsafe fn read(&self) {} }").is_empty());
	assert!(rules("trait Wire { /// # Safety\n/// Valid.\nunsafe fn read(&self); }").is_empty());
}

#[test]
fn a_safety_doc_must_start_with_its_heading_and_sit_on_an_unsafe_item() {
	// C2 allows the safety text and nothing else, so a description in front or a safe item must be flagged.
	assert_eq!(
		lines("/// Reads raw bytes.\n///\n/// # Safety\n/// Valid.\nunsafe fn read(pointer: *const u8) {}"),
		[1]
	);
	assert_eq!(lines("/// # Safety\n/// Valid.\nfn read(bytes: &[u8]) {}"), [1]);
}

#[test]
fn one_comment_is_one_breach_on_its_first_line() {
	// Counting lines instead of comments would make the number swing with the wrapping of each comment.
	assert_eq!(lines("fn first() {}\n// one\n// two\n\n// three\nfn second() {}\n// four\nfn third() {}"), [2, 7]);
	assert_eq!(
		lines("fn first() {}\n/// one\n/// two\n/// three\nfn second() {}\n/// four\nfn third() {}"),
		[2, 6]
	);
}

#[test]
fn a_doc_comment_on_the_first_line_is_flagged() {
	// The first line has no line before it, so the block grouping must never swallow it.
	assert_eq!(lines("/// Sweeps.\nfn sweep() {}"), [1]);
}

#[test]
fn a_comment_after_an_exempt_one_starts_its_own_breach() {
	// An exempt comment must end the run before it, otherwise the comment after it is merged away unreported.
	let text = "// one\nfn first() {\n\t// SAFETY: checked.\n\n\t// Then read it.\n\tunsafe { read() }\n}";
	assert_eq!(lines(text), [1, 5]);
}

#[test]
fn a_todo_or_fixme_comment_passes_c1() {
	// Open work must stay findable in the code, so its markers never count as narrative.
	assert!(rules("// TODO drop expired rows in one pass.\nfn sweep() {}").is_empty());
	assert!(rules("// FIXME: the sweep skips the last page.\nfn sweep() {}").is_empty());
	assert!(rules("fn sweep() {} // FIXME refactor to drop_expired_rows").is_empty());
	assert!(rules("/* TODO drop expired rows in one pass. */\nfn sweep() {}").is_empty());
	assert!(rules("// TODO drop expired rows\n// in one pass.\nfn sweep() {}").is_empty());
}

#[test]
fn only_an_upper_case_marker_at_the_start_of_a_comment_is_exempt() {
	// Otherwise any note that mentions the word, or a lower case spelling, becomes an opt-out.
	assert_eq!(rules("// todo drop expired rows.\nfn sweep() {}"), ["C1"]);
	assert_eq!(rules("// Drops rows, TODO make it one pass.\nfn sweep() {}"), ["C1"]);
	assert_eq!(lines("fn sweep() {\n\t// Drops rows.\n\t// TODO make it one pass.\n\tdrop_rows();\n}"), [2]);
}

#[test]
fn a_todo_in_a_doc_comment_breaks_c1() {
	// Doc comments are public text, so a marker must never turn one into a place for open work.
	assert_eq!(rules("/// TODO drop expired rows.\nfn sweep() {}"), ["C1"]);
}

#[test]
fn every_comment_in_the_examples_crate_passes_c1() {
	// The examples teach users, so their comments must stay while every other package path is still checked.
	let text = "//! Filters rows.\n\n/// Builds the database.\nfn main() {\n\t// Create the table.\n}";
	assert!(check(Path::new("pkg/rust/examples/examples/rql/03_filter_operator.rs"), text).unwrap().is_empty());
	let flagged = check(Path::new("pkg/rust/reifydb/src/settle/mod.rs"), text).unwrap();
	assert!(flagged.iter().any(|breach| breach.rule == "C1"));
}
