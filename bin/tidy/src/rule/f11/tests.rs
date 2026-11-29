// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::lines_of;

fn lines(text: &str) -> Vec<usize> {
	// Only F11 lines are kept, otherwise another rule firing on a snippet would hide a miss.
	lines_of("source.rs", text, "F11")
}

#[test]
fn an_else_if_breaks_f11_on_the_line_of_the_else() {
	// The breach must point at the chained case, never at the first if, which is legal alone.
	assert_eq!(lines("fn tier() {\n\tif small() {\n\t} else if medium() {\n\t}\n}"), [3]);
	assert_eq!(lines("fn tier() {\n\tif small() {\n\t}\n\telse if medium() {\n\t}\n}"), [4]);
}

#[test]
fn an_else_if_let_breaks_f11() {
	// A pattern in the chained case is still a chain, otherwise adding a let would be a way out.
	assert_eq!(lines("fn tier() {\n\tif small() {\n\t} else if let Some(row) = first() {\n\t}\n}"), [3]);
}

#[test]
fn every_case_of_a_chain_is_reported() {
	// Each chained case needs its own fix, so a long chain must never count as one breach.
	let text = "fn tier() {\n\tif small() {\n\t} else if medium() {\n\t} else if large() {\n\t} else {\n\t}\n}";
	assert_eq!(lines(text), [3, 4]);
}

#[test]
fn a_plain_else_passes_f11() {
	// Only the chain is banned, so an if with one else must never be flagged.
	assert!(lines("fn tier() {\n\tif small() {\n\t} else {\n\t}\n}").is_empty());
	assert!(lines("fn tier() {\n\tif small() {\n\t}\n\tif medium() {\n\t}\n}").is_empty());
	assert!(lines("fn tier() {\n\tif small() {\n\t} else {\n\t\tif medium() {\n\t\t}\n\t}\n}").is_empty());
}

#[test]
fn an_else_if_in_a_test_file_breaks_f11() {
	// The rule holds in tests too, so a test path must never switch it off.
	assert_eq!(lines_of("tests.rs", "fn tier() {\n\tif small() {\n\t} else if medium() {\n\t}\n}", "F11"), [3]);
}
