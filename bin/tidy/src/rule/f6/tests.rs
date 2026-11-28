// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::check;

fn lines_in(path: &str, text: &str) -> Vec<usize> {
	// Only this rule's breaches are kept, otherwise another rule firing on a snippet would hide a miss here.
	let found = check(Path::new(path), text).unwrap();
	found.iter().filter(|breach| breach.rule == "F6").map(|breach| breach.line).collect()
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
fn an_else_after_a_branch_that_leaves_breaks_f6() {
	// Each of the three exits ends the branch, so an else after any of them only indents the real work.
	assert_eq!(lines("fn expire(due: bool) {\n\tif due {\n\t\treturn;\n\t} else {\n\t\tremove();\n\t}\n}"), [4]);
	let text = "fn sweep(rows: &[Row]) {\n\tfor row in rows {\n\t\tif row.due {\n\t\t\tcontinue;\n\t\t} else {\n\t\t\tremove(row);\n\t\t}\n\t}\n}";
	assert_eq!(lines(text), [5]);
	assert_eq!(lines(&text.replace("continue", "break")), [5]);
}

#[test]
fn an_else_if_after_a_branch_that_leaves_breaks_f6() {
	// One more keyword must never let the same shape through.
	let text = "fn expire(timer: &Timer) {\n\tif timer.due {\n\t\treturn;\n\t} else if timer.stale {\n\t\tremove();\n\t}\n}";
	assert_eq!(lines(text), [4]);
}

#[test]
fn a_return_with_a_value_leaves_too() {
	// A guard in a function that returns something exits with a value, so that form must count as leaving.
	let text = "fn slot(due: bool) -> usize {\n\tif due {\n\t\treturn 0;\n\t} else {\n\t\tfind()\n\t}\n}";
	assert_eq!(lines(text), [4]);
}

#[test]
fn two_real_alternatives_pass_f6() {
	// The guide keeps else for two real alternatives, so a branch that stays must never be flagged.
	assert!(lines("fn expire(due: bool) {\n\tif due {\n\t\tremove();\n\t} else {\n\t\tkeep();\n\t}\n}").is_empty());
	assert!(lines("fn slot(due: bool) -> usize { if due { 0 } else { find() } }").is_empty());
}

#[test]
fn only_the_last_statement_of_a_branch_makes_it_leave() {
	// A return buried in a nested branch does not end this one, so calling it a guard would be wrong.
	let text = "fn expire(timer: &Timer) {\n\tif timer.due {\n\t\tif timer.stale {\n\t\t\treturn;\n\t\t}\n\t\tremove();\n\t} else {\n\t\tkeep();\n\t}\n}";
	assert!(lines(text).is_empty());
}

#[test]
fn a_branch_that_panics_is_not_a_leaving_branch() {
	// The guide lists three exits and no macro, so a name list must never creep into the rule.
	assert!(lines("fn expire(due: bool) {\n\tif due {\n\t\tpanic!(\"due\");\n\t} else {\n\t\tkeep();\n\t}\n}")
		.is_empty());
}

#[test]
fn a_function_body_ending_in_a_wrapping_if_breaks_f6() {
	// The limit must sit exactly at two statements, otherwise every one-line conditional call is flagged.
	assert_eq!(lines("fn expire(due: bool) {\n\tprepare();\n\tif due {\n\t\tclear();\n\t\treset();\n\t}\n}"), [3]);
	assert!(lines("fn expire(due: bool) {\n\tprepare();\n\tif due {\n\t\tclear();\n\t}\n}").is_empty());
	assert!(lines("fn expire(due: bool) {\n\tif due {\n\t}\n}").is_empty());
}

#[test]
fn methods_and_trait_defaults_are_function_bodies() {
	// Most code lives in impl blocks, so a rule that reads free functions only would see almost nothing.
	assert_eq!(
		lines(
			"impl Store {\n\tfn expire(&mut self) {\n\t\tif self.due {\n\t\t\tclear();\n\t\t\treset();\n\t\t}\n\t}\n}"
		),
		[3]
	);
	assert_eq!(
		lines(
			"trait Expire {\n\tfn expire(&mut self) {\n\t\tif due() {\n\t\t\tclear();\n\t\t\treset();\n\t\t}\n\t}\n}"
		),
		[3]
	);
	assert!(lines("trait Expire { fn expire(&mut self); }").is_empty());
}

#[test]
fn a_loop_body_ending_in_a_wrapping_if_breaks_f6() {
	// A loop has continue as its guard exit, so all three loop forms must be read like a function body.
	let body = "{\n\t\tif due() {\n\t\t\tclear();\n\t\t\treset();\n\t\t}\n\t}\n\tdone();\n}";
	assert_eq!(lines(&format!("fn sweep(rows: &[Row]) {{\n\tfor row in rows {body}")), [3]);
	assert_eq!(lines(&format!("fn sweep(rows: &[Row]) {{\n\twhile more() {body}")), [3]);
	assert_eq!(lines(&format!("fn sweep(rows: &[Row]) {{\n\tloop {body}")), [3]);
}

#[test]
fn a_wrapping_if_with_an_else_or_in_the_middle_passes_f6() {
	// Only a condition around the whole rest of a body is a missed guard; the other shapes go to review.
	assert!(lines(
		"fn expire(due: bool) {\n\tif due {\n\t\tclear();\n\t\treset();\n\t} else {\n\t\tkeep();\n\t}\n}"
	)
	.is_empty());
	assert!(lines("fn expire(due: bool) {\n\tif due {\n\t\tclear();\n\t\treset();\n\t}\n\tdone();\n}").is_empty());
}

#[test]
fn a_closure_or_a_plain_block_is_not_a_body() {
	// Neither has a guard exit of its own, so flagging them would ask for a return that changes the caller.
	assert!(lines(
		"fn sweep() {\n\tlet run = || {\n\t\tif due() {\n\t\t\tclear();\n\t\t\treset();\n\t\t}\n\t};\n\trun();\n}"
	)
	.is_empty());
	assert!(lines("fn sweep() {\n\t{\n\t\tif due() {\n\t\t\tclear();\n\t\t\treset();\n\t\t}\n\t}\n\tdone();\n}")
		.is_empty());
}

#[test]
fn both_halves_are_named_in_order_of_their_lines() {
	// A nested breach is found before its outer one, so the report must be sorted to read top to bottom.
	let text = "fn sweep(rows: &[Row]) {\n\tfor row in rows {\n\t\tif row.due {\n\t\t\tcontinue;\n\t\t} else {\n\t\t\tkeep();\n\t\t}\n\t}\n\tif more() {\n\t\tclear();\n\t\treset();\n\t}\n}";
	assert_eq!(lines(text), [5, 9]);
}

#[test]
fn f6_holds_in_a_test_file() {
	// Guard shape has no test exemption in the guide, so the place must never switch it off.
	assert_eq!(
		test_lines("fn expire(due: bool) {\n\tif due {\n\t\treturn;\n\t} else {\n\t\tremove();\n\t}\n}"),
		[4]
	);
}

#[test]
fn a_branch_that_does_work_and_then_leaves_is_a_leaving_branch() {
	// The exit is read from the end of the branch, otherwise a guard that logs first is no longer a guard.
	let text = "fn expire(due: bool) {\n\tif due {\n\t\tnote();\n\t\treturn;\n\t} else {\n\t\tremove();\n\t}\n}";
	assert_eq!(lines(text), [5]);
}
