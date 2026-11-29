// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::parse_file;

use super::judge;
use crate::rule::position::Line;

fn lines(text: &str) -> Vec<usize> {
	// The text must parse, otherwise an empty list would pass every "is free" assertion for nothing.
	judge(&parse_file(text).unwrap()).into_iter().map(Line::number).collect()
}

fn in_body(condition: &str) -> Vec<usize> {
	// The condition sits on line 2, otherwise a breach reported at the function line would pass unseen.
	lines(&format!("fn run(&self) {{\n\tif {condition} {{\n\t\twork();\n\t}}\n}}"))
}

#[test]
fn a_name_a_field_and_one_call_pass_f9() {
	// These are the only allowed forms, so flagging one would leave no legal way to write a condition.
	for condition in ["ready", "self.sealed", "self.batch.sealed", "pair.0", "true", "READY"] {
		assert!(in_body(condition).is_empty(), "{condition}");
	}
	for condition in ["is_due(now)", "self.is_due(now)", "self.batch.is_full()", "Row::is_live(row)"] {
		assert!(in_body(condition).is_empty(), "{condition}");
	}
}

#[test]
fn plain_values_with_a_reference_a_deref_or_an_index_pass_f9() {
	// A reference or an index adds no question, so flagging it would force a local for every borrow.
	for condition in ["*flag", "flags[slot]", "flags[self.slot]", "seen.contains(&key)", "self.holds(&mut *row)"] {
		assert!(in_body(condition).is_empty(), "{condition}");
	}
	assert!(in_body("self.is_due(now, 0, \"text\")").is_empty());
}

#[test]
fn a_try_and_an_await_after_the_call_pass_f9() {
	// A fallible or async question is still one question, so its marker must never count as a second step.
	for condition in ["self.exists(key)?", "self.is_ready().await", "self.exists(key).await?", "ready?"] {
		assert!(in_body(condition).is_empty(), "{condition}");
	}
}

#[test]
fn a_comparison_breaks_f9() {
	// A comparison is the thing the reader has to work out, so every operator must be caught.
	for operator in ["==", "!=", "<", "<=", ">", ">="] {
		assert_eq!(in_body(&format!("rows {operator} limit")), [2], "{operator}");
	}
	assert_eq!(in_body("rows.len() > limit"), [2]);
}

#[test]
fn a_join_and_a_negation_break_f9() {
	// Two questions in one condition and a flipped question both make the reader combine answers.
	assert_eq!(in_body("first.is_full() && second.is_sealed()"), [2]);
	assert_eq!(in_body("first.is_full() || second.is_sealed()"), [2]);
	assert_eq!(in_body("!self.is_due(now)"), [2]);
	assert_eq!(in_body("!done"), [2]);
}

#[test]
fn a_chain_and_work_in_an_argument_break_f9() {
	// One call means one step, otherwise a whole pipeline could stand in a condition as "a call".
	assert_eq!(in_body("self.batch().is_full()"), [2]);
	assert_eq!(in_body("rows.iter().any(Row::is_live)"), [2]);
	assert_eq!(in_body("self.is_due(clock.now())"), [2]);
	assert_eq!(in_body("self.is_due(now - skew)"), [2]);
	assert_eq!(in_body("self.rows().sealed"), [2]);
	assert_eq!(in_body("rows.first().is_some_and(|row| row.sealed)"), [2]);
}

#[test]
fn a_macro_and_arithmetic_break_f9() {
	// A macro can hide a comparison and arithmetic is not a question, so neither is a name or a call.
	assert_eq!(in_body("matches!(kind, Kind::Timer)"), [2]);
	assert_eq!(in_body("left + right"), [2]);
}

#[test]
fn an_else_if_and_a_while_are_judged_like_an_if() {
	// Every branch on a yes or no is a condition, so a second keyword must never be a way around the rule.
	assert_eq!(lines("fn run() {\n\tif ready {\n\t} else if rows > limit {\n\t}\n}"), [3]);
	assert_eq!(lines("fn run() {\n\twhile cursor < end {\n\t\tstep();\n\t}\n}"), [2]);
	assert!(lines("fn run() {\n\twhile self.has_more() {\n\t\tstep();\n\t}\n}").is_empty());
}

#[test]
fn a_match_guard_is_judged() {
	// A guard branches on a yes or no like an if, otherwise every comparison would move into a guard.
	assert_eq!(
		lines(
			"fn run() {\n\tmatch next {\n\t\tSome(row) if row.version > floor => keep(),\n\t\t_ => skip(),\n\t}\n}"
		),
		[3]
	);
	assert!(lines(
		"fn run() {\n\tmatch next {\n\t\tSome(row) if row.is_live() => keep(),\n\t\t_ => skip(),\n\t}\n}"
	)
	.is_empty());
}

#[test]
fn a_pattern_is_not_a_condition() {
	// A pattern takes a value apart and asks no yes or no, so flagging it would ban the guard form itself.
	assert!(in_body("let Some(row) = next").is_empty());
	assert!(lines("fn run() {\n\twhile let Some(row) = next() {\n\t\tstep();\n\t}\n}").is_empty());
	assert!(lines("fn run() {\n\tmatch next {\n\t\tSome(row) => keep(),\n\t\t_ => skip(),\n\t}\n}").is_empty());
}

#[test]
fn each_part_after_an_if_let_must_be_one_question() {
	// The tail of an if let is a real condition, so a comparison there must never ride in on the pattern.
	assert!(in_body("let Some(row) = next && row.is_live()").is_empty());
	assert!(in_body("let Some(row) = next && row.is_live() && self.sealed").is_empty());
	assert_eq!(in_body("let Some(row) = next && row.version > floor"), [2]);
	assert_eq!(in_body("let Some(row) = next && row.is_live() && row.version > floor"), [2]);
	assert_eq!(in_body("let Some(row) = next && (row.is_live() && self.sealed)"), [2]);
}

#[test]
fn a_closure_that_ends_in_a_raw_answer_breaks_f9() {
	// A closure is a condition handed to someone else, so its answer must be named like any other.
	assert_eq!(lines("fn run() {\n\trows.iter().filter(|row| row.version > floor);\n}"), [2]);
	assert_eq!(lines("fn run() {\n\trows.iter().filter(|row| row.live && row.sealed);\n}"), [2]);
	assert_eq!(lines("fn run() {\n\trows.iter().filter(|row| row.live || row.sealed);\n}"), [2]);
	assert_eq!(lines("fn run() {\n\trows.iter().filter(|row| !row.is_live(now));\n}"), [2]);
	assert_eq!(lines("fn run() {\n\trows.iter().filter(|row| (row.version > floor));\n}"), [2]);
}

#[test]
fn the_last_expression_of_a_closure_block_is_its_answer() {
	// A block must not hide the comparison, otherwise braces would be the way around the rule.
	assert_eq!(
		lines("fn run() {\n\trows.retain(|row| {\n\t\tlet age = age_of(row);\n\t\tage < limit\n\t});\n}"),
		[2]
	);
	assert!(lines("fn run() {\n\trows.retain(|row| {\n\t\tlet late = row.age < limit;\n\t\tlate\n\t});\n}")
		.is_empty());
	assert!(lines("fn run() {\n\trows.for_each(|row| {\n\t\tlet late = row.age < limit;\n\t});\n}").is_empty());
}

#[test]
fn a_closure_that_calls_the_question_or_does_other_work_passes_f9() {
	// Calling the question is the required form and arithmetic is no question, so neither may be flagged.
	assert!(lines("fn run() { rows.iter().filter(|row| row.is_live(now)); }").is_empty());
	assert!(lines("fn run() { rows.iter().filter(|row| expiry.is_stale(row)); }").is_empty());
	assert!(lines("fn run() { sizes.iter().map(|size| size + 1); }").is_empty());
	assert!(lines("fn run() { rows.iter().map(|row| row.key); }").is_empty());
}

#[test]
fn a_closure_that_only_forwards_its_argument_breaks_f9() {
	// The path says the same with less, so the wrapper must be caught or both spellings would spread.
	assert_eq!(lines("fn run() {\n\trows.iter().any(|row| row.is_live());\n}"), [2]);
	assert_eq!(lines("fn run() {\n\tnames.iter().map(|name| name.to_string());\n}"), [2]);
}

#[test]
fn a_closure_that_does_more_than_forward_passes_f9() {
	// Only the bare wrapper has a path form, so anything with a second value must stay a closure.
	assert!(lines("fn run() { rows.iter().any(|row| row.is_live(now)); }").is_empty());
	assert!(lines("fn run() { rows.iter().any(|row| other.is_live()); }").is_empty());
	assert!(lines("fn run() { rows.iter().any(|(key, row)| row.is_live()); }").is_empty());
	assert!(lines("fn run() { pairs.iter().map(|left, right| left.len()); }").is_empty());
	assert!(lines("fn run() { rows.iter().any(|row| row.inner.is_live()); }").is_empty());
	assert!(lines("fn run() { rows.iter().any(|row| { row.is_live() }); }").is_empty());
}

#[test]
fn the_result_of_a_question_function_is_free_and_its_inside_is_not() {
	// The answer is where the comparison lives, yet a condition on the way to it is a condition like any other.
	assert!(lines("fn is_due(&self, now: Instant) -> bool {\n\tnow >= self.due && !self.sealed\n}").is_empty());
	assert!(lines("fn is_due(&self) -> Result<bool, ClockError> {\n\tOk(self.now()? >= self.due)\n}").is_empty());
	assert_eq!(
		lines("fn is_due(&self) -> bool {\n\tif self.rows > self.limit {\n\t\treturn false;\n\t}\n\ttrue\n}"),
		[2]
	);
	assert_eq!(lines("fn has_stale(&self) -> bool {\n\tself.rows.iter().any(|row| row.at < self.now)\n}"), [2]);
}

#[test]
fn a_named_local_is_a_legal_way_to_ask() {
	// The local is the allowed fallback, so a comparison in a let must never be flagged.
	assert!(lines("fn run() {\n\tlet late = now > due;\n\tif late {\n\t\twork();\n\t}\n}").is_empty());
}

#[test]
fn every_condition_and_closure_is_its_own_breach() {
	// Each is its own fix, so merging them would hide work from the count.
	let text = "fn run() {\n\tif rows > limit {\n\t\tif !ready {\n\t\t\trows.retain(|row| row.at > now);\n\t\t}\n\t}\n}";
	assert_eq!(lines(text), [2, 3, 4]);
}

#[test]
fn a_condition_inside_a_closure_and_a_closure_inside_a_condition_are_both_judged() {
	// Nesting must never hide a condition, otherwise a closure body would be a free zone.
	assert_eq!(
		lines("fn run() {\n\trows.for_each(|row| {\n\t\tif row.at > now {\n\t\t\tdrop(row);\n\t\t}\n\t});\n}"),
		[3]
	);
	assert_eq!(lines("fn run() {\n\tif rows.any(|row| row.at > now) {\n\t\twork();\n\t}\n}"), [2, 2]);
}

#[test]
fn brackets_around_one_question_add_nothing() {
	// Brackets change no meaning, so they must neither free a comparison nor flag a lone call.
	assert!(in_body("(self.is_due(now))").is_empty());
	assert!(in_body("self.holds((row))").is_empty());
	assert_eq!(in_body("(rows > limit)"), [2]);
}

#[test]
fn work_under_a_reference_a_deref_or_an_index_breaks_f9() {
	// A wrapper must never hide a second call, otherwise any chain passes behind an ampersand.
	assert_eq!(in_body("seen.contains(&self.key())"), [2]);
	assert_eq!(in_body("*self.flag()"), [2]);
	assert_eq!(in_body("flags[self.slot()]"), [2]);
	assert_eq!(in_body("self.flags()[slot]"), [2]);
}

#[test]
fn a_plain_function_call_is_held_to_the_same_limits_as_a_method_call() {
	// Both spellings are one call, so a free function must never be the looser way to write a chain.
	assert_eq!(in_body("is_due(clock.now())"), [2]);
	assert_eq!(in_body("is_due(now, clock.now())"), [2]);
	assert_eq!(in_body("self.is_due(now, clock.now())"), [2]);
	assert_eq!(in_body("self.pick()(row)"), [2]);
}

#[test]
fn a_question_on_either_side_of_an_if_let_is_judged() {
	// The pattern may stand anywhere in the chain, so its place must never decide what is checked.
	assert!(in_body("self.sealed && let Some(row) = next").is_empty());
	assert_eq!(in_body("row.version > floor && let Some(row) = next"), [2]);
	assert_eq!(in_body("self.sealed && let Some(row) = next && row.version > floor"), [2]);
}

#[test]
fn every_comparison_in_a_closure_breaks_f9() {
	// A closure with any comparison is an unnamed question, so no operator may slip through.
	for operator in ["==", "!=", "<", "<=", ">", ">="] {
		let text = format!("fn run() {{\n\trows.iter().filter(|row| row.at {operator} now);\n}}");
		assert_eq!(lines(&text), [2], "{operator}");
	}
}

#[test]
fn a_closure_block_that_ends_in_a_statement_has_no_answer() {
	// A block closed by a semicolon returns nothing, so there is no answer that could need a name.
	assert!(lines("fn run() {\n\trows.for_each(|row| {\n\t\trow.at < now;\n\t});\n}").is_empty());
}

#[test]
fn a_condition_inside_a_while_body_or_a_guard_is_judged() {
	// Nesting must never hide a condition, otherwise a loop body or a guard would be a free zone.
	assert_eq!(
		lines("fn run() {\n\twhile self.has_more() {\n\t\tif rows > limit {\n\t\t\tstop();\n\t\t}\n\t}\n}"),
		[3]
	);
	let text = "fn run() {\n\tmatch next {\n\t\tSome(row) if rows.any(|other| other.at > now) => keep(),\n\t\t_ => skip(),\n\t}\n}";
	assert_eq!(lines(text), [3, 3]);
}
