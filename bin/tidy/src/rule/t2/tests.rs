// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::{check, tests::rules};

fn test_rules(text: &str) -> Vec<&'static str> {
	// The text is checked as a test file, otherwise M2 reports the test itself and clouds the result.
	check(Path::new("crates/store/src/scan/tests.rs"), text).unwrap().iter().map(|breach| breach.rule).collect()
}

#[test]
fn a_bare_ignore_breaks_t2() {
	// A skipped test with no reason is a hidden defect, so the bare marker must be flagged.
	assert_eq!(test_rules("#[test]\n#[ignore]\nfn scan_is_ordered() {}"), ["T2"]);
}

#[test]
fn an_ignore_with_a_reason_passes_t2() {
	// The guide allows a skip that states why, so the reasoned form must never be flagged.
	assert!(test_rules("#[test]\n#[ignore = \"needs a 10 GB data set\"]\nfn scan_is_ordered() {}").is_empty());
}

#[test]
fn an_empty_reason_breaks_t2() {
	// Otherwise an empty string becomes the way to keep a bare ignore.
	assert_eq!(test_rules("#[test]\n#[ignore = \"\"]\nfn scan_is_ordered() {}"), ["T2"]);
	assert_eq!(test_rules("#[test]\n#[ignore = \"  \"]\nfn scan_is_ordered() {}"), ["T2"]);
}

#[test]
fn t2_holds_in_every_file_and_names_the_line_of_the_marker() {
	// A test still sitting in a source file must not escape, and the report must point at the marker.
	assert_eq!(rules("#[test]\n#[ignore]\nfn scan_is_ordered() {}"), ["M2", "T2"]);
	let found = check(Path::new("tests.rs"), "#[test]\n#[ignore]\nfn scan_is_ordered() {}").unwrap();
	assert_eq!((found[0].rule, found[0].line.number()), ("T2", 2));
}

#[test]
fn other_attributes_pass_t2() {
	// Only the ignore marker is the rule's business; a name that merely holds the word must never be flagged.
	assert!(test_rules("#[test]\n#[should_panic]\nfn scan_is_ordered() {}").is_empty());
	assert!(test_rules("#[allow(ignore_me)]\nfn helper() {}").is_empty());
}
