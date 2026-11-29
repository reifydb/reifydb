// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::{check, tests::rules};

const HEADER: &str = "// SPDX-License-Identifier: Apache-2.0\n// Copyright (c) 2026 ReifyDB\n";

fn test_rules(text: &str) -> Vec<&'static str> {
	// The text is checked as a test file, otherwise C3 never runs and every assertion passes for nothing.
	check(Path::new("crates/store/src/scan/tests.rs"), text).unwrap().iter().map(|breach| breach.rule).collect()
}

#[test]
fn one_line_passes_and_two_lines_break_c3() {
	// The limit must sit exactly at one line, otherwise the rule drifts into allowing short paragraphs.
	assert!(test_rules("fn helper() {\n\t// Must stay sorted.\n\tlet rows = 0;\n}").is_empty());
	assert_eq!(
		test_rules(
			"fn helper() {\n\t// Must stay sorted,\n\t// otherwise the merge fails.\n\tlet rows = 0;\n}"
		),
		["C3"]
	);
}

#[test]
fn a_blank_line_does_not_split_a_comment() {
	// Otherwise one blank line turns any long comment into a row of one-liners.
	assert_eq!(
		test_rules(
			"fn helper() {\n\t// Must stay sorted.\n\n\t// Otherwise the merge fails.\n\tlet rows = 0;\n}"
		),
		["C3"]
	);
}

#[test]
fn comments_with_code_between_them_are_separate() {
	// Two one-line comments on two statements are two thoughts and must never be counted as one.
	let text = "fn helper() {\n\t// Must stay sorted.\n\tlet rows = 0;\n\t// Never empty here.\n\tlet more = 0;\n}";
	assert!(test_rules(text).is_empty());
}

#[test]
fn a_trailing_comment_is_its_own_comment() {
	// It belongs to its line of code, so the comment below it must never make it a two-line comment.
	let text = "fn helper() {\n\tlet rows = 0; // must stay sorted\n\t// Never empty here.\n\tlet more = 0;\n}";
	assert!(test_rules(text).is_empty());
}

#[test]
fn a_block_comment_over_several_lines_breaks_c3() {
	// The other spelling of a long comment must be held to the same limit.
	assert_eq!(test_rules("fn helper() {\n\t/* Must stay sorted,\n\totherwise the merge fails. */\n}"), ["C3"]);
	assert!(test_rules("fn helper() {\n\t/* Must stay sorted. */\n}").is_empty());
}

#[test]
fn the_license_header_passes_c3_and_narrative_below_it_does_not() {
	// The header is two lines by law, while the top of a test file must never become room for narrative.
	let attribution = "// This file includes code from another project.\n//   Copyright (c) 2024 Someone\n";
	assert!(test_rules(&format!("{HEADER}\nfn helper() {{}}")).is_empty());
	assert!(test_rules(&format!("{HEADER}\n{attribution}\nfn helper() {{}}")).is_empty());
	assert_eq!(
		test_rules(&format!("{HEADER}\n// These tests cover the scan,\n// one case each.\nfn helper() {{}}")),
		["C3"]
	);
}

#[test]
fn doc_comments_are_not_counted_by_c3() {
	// The rule is about plain comments in tests; a doc comment on a helper is another matter.
	assert!(test_rules("/// Builds rows.\n/// Sorted by key.\nfn helper() {}").is_empty());
}

#[test]
fn c3_does_not_run_in_a_source_file() {
	// There C1 already forbids the comment, so a second report would count one comment twice.
	assert_eq!(
		rules("fn sweep() {\n\t// Must stay sorted,\n\t// otherwise the merge fails.\n\tdrop_rows();\n}"),
		["C1"]
	);
}

#[test]
fn a_c3_breach_names_the_first_line_of_the_comment() {
	// The report must point at where the comment starts, and only once per comment.
	let text = "fn helper() {\n\tlet rows = 0;\n\t// Must stay sorted,\n\t// otherwise the merge fails,\n\t// always.\n}";
	let found = check(Path::new("tests.rs"), text).unwrap();
	assert_eq!(found.len(), 1);
	assert_eq!((found[0].rule, found[0].line.number()), ("C3", 3));
}
