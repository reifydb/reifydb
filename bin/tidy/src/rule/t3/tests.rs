// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::{check, tests::rules};

fn test_rules(text: &str) -> Vec<&'static str> {
	// The text is checked as a test file, otherwise T3 never runs and every assertion passes for nothing.
	check(Path::new("crates/store/src/scan/tests.rs"), text).unwrap().iter().map(|breach| breach.rule).collect()
}

#[test]
fn a_comment_above_a_test_breaks_t3() {
	// A comment above the attribute drifts away from the test, so it must be flagged.
	assert_eq!(test_rules("// An unordered scan must fail.\n#[test]\nfn scan_is_ordered() {}"), ["T3"]);
	assert_eq!(
		test_rules("// An unordered scan must fail.\n#[tokio::test]\nasync fn scan_is_ordered() {}"),
		["T3"]
	);
}

#[test]
fn a_blank_line_between_comment_and_test_does_not_help() {
	// Otherwise one blank line is the way to keep the narration above the test.
	assert_eq!(
		test_rules("fn helper() {}\n\n// An unordered scan must fail.\n\n#[test]\nfn scan_is_ordered() {}"),
		["T3"]
	);
}

#[test]
fn a_doc_comment_above_a_test_breaks_t3() {
	// The guide says nothing is written above the test, so the doc spelling must not pass.
	assert_eq!(test_rules("/// An unordered scan must fail.\n#[test]\nfn scan_is_ordered() {}"), ["T3"]);
	assert_eq!(test_rules("#[test]\n/// An unordered scan must fail.\nfn scan_is_ordered() {}"), ["T3"]);
}

#[test]
fn a_comment_between_the_attribute_and_the_fn_breaks_t3() {
	// The gap under the attribute is still outside the body, so it must not become the new place.
	assert_eq!(test_rules("#[test]\n// An unordered scan must fail.\nfn scan_is_ordered() {}"), ["T3"]);
	assert_eq!(test_rules("#[test]\n/* Must fail. */ fn scan_is_ordered() {}"), ["T3"]);
}

#[test]
fn a_comment_inside_the_body_passes_t3() {
	// Inside the body is where the guide wants the comment, so it must never be flagged.
	assert!(test_rules("#[test]\nfn scan_is_ordered() {\n\t// An unordered scan must fail.\n}").is_empty());
	assert!(test_rules("#[test]\nfn scan_is_ordered() { /* must fail */ }").is_empty());
}

#[test]
fn a_comment_above_a_helper_passes_t3() {
	// Helpers and fixtures are left to review by the guide, so tidy must not flag them.
	assert!(test_rules("// Builds sorted rows.\nfn helper() {}\n\n#[test]\nfn scan_is_ordered() {}").is_empty());
}

#[test]
fn a_trailing_comment_on_the_line_before_a_test_passes_t3() {
	// It belongs to the code on its own line, never to the test below it.
	assert!(test_rules("fn helper() {} // must stay sorted\n#[test]\nfn scan_is_ordered() {}").is_empty());
}

#[test]
fn the_license_header_above_the_first_test_passes_t3() {
	// A test file may start with a test, and the header above it is legal text, never narration.
	let text = "// SPDX-License-Identifier: Apache-2.0\n// Copyright (c) 2026 ReifyDB\n\n#[test]\nfn scan_is_ordered() {}";
	assert!(test_rules(text).is_empty());
}

#[test]
fn t3_does_not_run_in_a_source_file() {
	// There M2 and C1 already report the test and the comment, so a third report would count it again.
	assert_eq!(rules("// An unordered scan must fail.\n#[test]\nfn scan_is_ordered() {}"), ["M2", "C1"]);
}

#[test]
fn a_t3_breach_names_the_line_of_the_comment() {
	// The report must point at the comment to move, never at the test below it.
	let text = "fn helper() {}\n\n// An unordered scan must fail.\n#[test]\nfn scan_is_ordered() {}";
	let found = check(Path::new("tests.rs"), text).unwrap();
	assert_eq!(found.len(), 1);
	assert_eq!((found[0].rule, found[0].line.number()), ("T3", 3));
}
