// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::lines_of;

fn lines(text: &str) -> Vec<usize> {
	// Only F1 lines are kept, otherwise another rule firing on a snippet would hide a miss.
	lines_of("source.rs", text, "F1")
}

fn steering(body: &str) -> Vec<usize> {
	// The helper is declared in the same file, otherwise no body here would count as steering.
	let helpers = "\tfn store_rows(&self) {}\n\tfn is_open(&self) -> bool { true }";
	lines(&format!("impl Batch {{\n\tfn flush(&mut self) {{\n{body}\n\t}}\n{helpers}\n}}"))
}

#[test]
fn a_working_function_is_free_to_compute() {
	// A function that calls no helper of its own must never be judged, whatever work it holds.
	assert!(lines("fn total(rows: &[Row]) -> usize { rows.iter().map(|row| row.size + 1).sum() }").is_empty());
	assert!(steering("self.count += 1;\nself.rows.iter().count();").is_empty());
}

#[test]
fn a_step_passes_f1_in_every_form() {
	// A step is the one thing a steering body is made of, so no form of it may ever be flagged.
	assert!(steering("self.store_rows();").is_empty());
	assert!(steering("let rows = self.store_rows();").is_empty());
	assert!(steering("self.store_rows()?;").is_empty());
	assert!(steering("self.store_rows().await?;").is_empty());
	assert!(steering("self.store_rows();\nself.index.remove(&self.key, self.rows[0]);").is_empty());
}

#[test]
fn work_next_to_a_step_breaks_f1_on_its_own_line() {
	// Arithmetic, a chain and a closure are the three kinds of work the guide bans by name.
	assert_eq!(steering("self.store_rows();\nself.count += 1;"), [4]);
	assert_eq!(steering("self.store_rows();\nself.rows.iter().count();"), [4]);
	assert_eq!(steering("self.store_rows();\nself.rows.retain(|row| row.live);"), [4]);
	assert_eq!(steering("self.store_rows();\nlet total = self.left + self.right;"), [4]);
}

#[test]
fn every_bad_statement_is_reported_alone() {
	// One breach per statement, otherwise the report cannot say which line to move out.
	assert_eq!(steering("self.count += 1;\nself.store_rows();\nself.rows.iter().count();"), [3, 5]);
}

#[test]
fn a_call_inside_an_argument_breaks_f1() {
	// An argument must be a plain value, otherwise two steps hide in one line.
	assert_eq!(steering("self.write(&self.store_rows());"), [3]);
}

#[test]
fn a_question_never_makes_a_function_steering() {
	// F9 puts a question in most functions, so counting it would make every function steering.
	assert!(steering("if self.is_open() {\nself.count += 1;\n}").is_empty());
}

#[test]
fn a_helper_is_called_through_self_or_by_its_bare_name() {
	// Only these call forms reach a function of the same file; any other receiver is foreign.
	assert_eq!(steering("self.count += 1;\nself.store_rows();"), [3]);
	assert_eq!(steering("self.count += 1;\nSelf::store_rows(self);"), [3]);
	assert_eq!(steering("self.count += 1;\nstore_rows(self);"), [3]);
	assert!(steering("self.count += 1;\nother.store_rows();").is_empty());
	assert!(steering("self.count += 1;\nOther::store_rows(self);").is_empty());
	assert!(steering("self.count += 1;\nself.store.store_rows();").is_empty());
	assert_eq!(
		lines(
			"trait Store {\n\tfn store_rows(&self);\n}\nimpl Batch {\n\tfn flush(&mut self) {\n\t\tself.store_rows();\n\t\tself.count += 1;\n\t}\n}"
		),
		[7]
	);
}

#[test]
fn a_helper_is_called_through_a_type_of_the_same_file() {
	// A path through a local type reaches a local function, otherwise renaming self to the type dodges F1.
	let declared = "struct Other;\nenum Kind {}\n";
	assert_eq!(
		lines(&format!(
			"{declared}impl Batch {{\n\tfn flush(&mut self) {{\n\t\tself.count += 1;\n\t\tOther::store_rows(self);\n\t}}\n\tfn store_rows(&self) {{}}\n}}"
		)),
		[5]
	);
	assert_eq!(
		lines(&format!(
			"{declared}impl Batch {{\n\tfn flush(&mut self) {{\n\t\tself.count += 1;\n\t\tKind::store_rows(self);\n\t}}\n\tfn store_rows(&self) {{}}\n}}"
		)),
		[5]
	);
	assert!(lines("impl Batch {\n\tfn flush(&mut self) {\n\t\tself.count += 1;\n\t\tVec::store_rows(self);\n\t}\n\tfn store_rows(&self) {}\n}").is_empty());
	assert!(lines(&format!("{declared}impl Batch {{\n\tfn flush(&mut self) {{\n\t\tself.count += 1;\n\t\tOther::default();\n\t\tSelf::default();\n\t}}\n\tfn store_rows(&self) {{}}\n}}")).is_empty());
}

#[test]
fn a_helper_call_inside_a_closure_still_makes_the_function_steering() {
	// A closure must never be a way out, otherwise any work passes by being wrapped in one.
	assert_eq!(steering("self.rows.iter().for_each(|row| self.store_rows());"), [3]);
}

#[test]
fn a_guard_holds_only_a_return() {
	// A guard that does more than leave is a second body, so only the bare return may pass.
	assert!(steering("if self.is_open() {\nreturn;\n}\nself.store_rows();").is_empty());
	assert!(steering("let Some(row) = self.rows.first() else {\nreturn;\n};\nself.store_rows();").is_empty());
	assert!(steering("if self.is_open() {\npanic!(\"closed\");\n}\nself.store_rows();").is_empty());
	assert!(steering("let Some(row) = self.rows.first() else {\npanic!(\"empty\");\n};\nself.store_rows();")
		.is_empty());
	assert_eq!(steering("if self.is_open() {\nself.store_rows();\nreturn;\n}"), [3]);
	assert_eq!(steering("let Some(row) = self.rows.first() else {\nself.store_rows();\nreturn;\n};"), [3]);
	assert!(steering("if self.is_open() {\nself.store_rows();\n}").is_empty());
	assert!(steering("if let Some(row) = self.rows.first() {\nself.store_rows();\n}").is_empty());
	assert_eq!(steering("if self.is_open() {\nself.store_rows();\nself.close();\n}"), [3]);
	assert_eq!(steering("if let Some(row) = self.rows.iter().next() {\nself.store_rows();\n}"), [3]);
	assert_eq!(steering("let Some(row) = self.rows.iter().next() else {\nreturn;\n};\nself.store_rows();"), [3]);
	assert_eq!(steering("if self.is_open() {\nreturn self.left + 1;\n}\nself.store_rows();"), [3]);
}

#[test]
fn a_branch_passes_only_when_each_arm_is_one_step() {
	// An arm with two statements is a block of work, so it must be flagged at the branch.
	assert!(steering("if self.is_open() {\nself.store_rows();\n} else {\nself.close();\n}").is_empty());
	assert!(steering("match self.kind {\nKind::Row => self.store_rows(),\nKind::Other => self.close(),\n}")
		.is_empty());
	assert_eq!(steering("if self.is_open() {\nself.store_rows();\nself.close();\n} else {\nself.close();\n}"), [3]);
	assert_eq!(
		steering(
			"match self.kind {\nKind::Row => {\nself.store_rows();\nself.close();\n}\n_ => self.close(),\n}"
		),
		[3]
	);
	assert_eq!(
		steering(
			"if self.is_open() {\nself.store_rows();\n} else if self.is_full() {\nself.close();\n} else {\nself.close();\n}"
		),
		[3]
	);
	assert_eq!(steering("if self.is_open() {\nself.store_rows();\n} else {\nself.close();\nself.close();\n}"), [3]);
	assert_eq!(steering("match self.rows.iter().count() {\n_ => self.store_rows(),\n}"), [3]);
}

#[test]
fn a_loop_passes_only_when_its_body_is_one_step() {
	// A loop with two statements is work, so it must be flagged at the loop.
	assert!(steering("for row in &self.rows {\nself.store_rows();\n}").is_empty());
	assert!(steering("while self.is_open() {\nself.store_rows();\n}").is_empty());
	assert_eq!(steering("for row in &self.rows {\nself.store_rows();\nself.close();\n}"), [3]);
	assert_eq!(steering("for row in self.rows.iter().rev() {\nself.store_rows();\n}"), [3]);
	assert!(steering("self.store_rows();\nfor row in &self.rows {\ninfo!(\"row\");\n}").is_empty());
	assert!(steering("loop {\nself.store_rows();\n}").is_empty());
	assert_eq!(steering("self.store_rows();\nfor row in &self.rows {\nself.count += 1;\n}"), [4]);
	assert_eq!(steering("while self.is_open() {\nself.store_rows();\nself.close();\n}"), [3]);
	assert_eq!(steering("loop {\nself.store_rows();\nself.close();\n}"), [3]);
}

#[test]
fn a_plain_value_may_be_assigned_or_bound() {
	// A copy of a plain value does no work, so it must pass while any computed value does not.
	assert!(steering("self.store_rows();\nself.flushed_at = now;").is_empty());
	assert!(steering("let floor = self.floor;\nself.store_rows();").is_empty());
	assert!(steering("let batch = Batch { rows: self.rows, floor };\nself.store_rows();").is_empty());
	assert_eq!(steering("let batch = Batch { rows: Vec::new() };\nself.store_rows();"), [3]);
	assert_eq!(steering("self.store_rows();\nself.flushed_at = now + 1;"), [4]);
	assert!(steering("let floor: usize;\nself.store_rows();").is_empty());
	assert_eq!(steering("self.store_rows();\nself.rows.last_mut().size = now;"), [4]);
}

#[test]
fn a_macro_call_is_a_step() {
	// The inside of a macro cannot be read, so the call itself must count as one step.
	assert!(steering("debug_assert!(self.rows.len() <= 3);\nself.store_rows();").is_empty());
	assert!(steering("let rows = vec![self.first, self.second];\nself.store_rows();").is_empty());
}

#[test]
fn a_result_is_a_plain_value_one_call_or_built_from_plain_values() {
	// The result is the last line a reader sees, so work there must be flagged like anywhere else.
	assert!(steering("self.store_rows();\nOk(())").is_empty());
	assert!(steering("self.store_rows();\n(self.first, self.second)").is_empty());
	assert!(steering("self.store_rows();\nBatch { rows: self.rows, floor }").is_empty());
	assert_eq!(steering("self.store_rows();\nOk(self.left + self.right)"), [4]);
	assert_eq!(steering("self.store_rows();\nBatch { rows: self.rows.clone() }"), [4]);
	assert!(steering("self.store_rows();\nreturn Ok(());").is_empty());
	assert_eq!(steering("self.store_rows();\n(self.first, self.left + 1)"), [4]);
	assert_eq!(steering("self.store_rows();\nreturn self.left + 1;"), [4]);
}

#[test]
fn the_result_of_a_question_is_free_and_nothing_else_in_it() {
	// F9 sends every comparison into a question, so its result must pass while its other lines are judged.
	let helper = "\tfn count_rows(&self) -> usize { 0 }\n}";
	let answer = "impl Batch {\n\tfn is_due(&self) -> bool {\n\t\tself.is_open() || self.count_rows() > 3\n\t}";
	assert!(lines(&format!("{answer}\n{helper}")).is_empty());
	let fallible = "impl Batch {\n\tfn is_due(&self) -> Result<bool, Error> {\n\t\tOk(self.count_rows() > 3)\n\t}";
	assert!(lines(&format!("{fallible}\n{helper}")).is_empty());
	let work = "impl Batch {\n\tfn is_due(&self) -> bool {\n\t\tlet total = self.count_rows() + 1;\n\t\ttotal > 3\n\t}";
	assert_eq!(lines(&format!("{work}\n{helper}")), [3]);
	let early = "impl Batch {\n\tfn is_due(&self) -> bool {\n\t\treturn self.count_rows() > 3;\n\t}";
	assert_eq!(lines(&format!("{early}\n{helper}")), [3]);
	let number = "impl Batch {\n\tfn total(&self) -> usize {\n\t\tself.count_rows() + 1\n\t}";
	assert_eq!(lines(&format!("{number}\n{helper}")), [3]);
}

#[test]
fn a_nested_function_is_judged_alone() {
	// Its calls belong to it, otherwise the outer function is blamed for a body it does not hold.
	let outer =
		"impl Batch {\n\tfn flush(&mut self) {\n\t\tself.count += 1;\n\t\tfn inner() { store_rows(); }\n\t}\n}";
	assert!(lines(&format!("{outer}\nfn store_rows() {{}}")).is_empty());
	let inner = "fn flush() {\n\tfn inner(left: u8) {\n\t\tstore_rows();\n\t\tlet total = left + 1;\n\t}\n}";
	assert_eq!(lines(&format!("{inner}\nfn store_rows() {{}}")), [4]);
}

#[test]
fn a_trait_method_with_a_body_is_judged() {
	// The trait fixes the signature, never the body, so the body must be read like any other.
	let helper = "impl Batch {\n\tfn store_rows(&self) {}\n}";
	assert_eq!(
		lines(&format!(
			"impl Flush for Batch {{\n\tfn flush(&mut self) {{\n\t\tself.store_rows();\n\t\tself.count += 1;\n\t}}\n}}\n{helper}"
		)),
		[4]
	);
	assert_eq!(
		lines(&format!(
			"trait Flush {{\n\tfn flush(&mut self) {{\n\t\tself.store_rows();\n\t\tself.count += 1;\n\t}}\n}}\n{helper}"
		)),
		[4]
	);
}

#[test]
fn a_test_file_is_not_checked() {
	// A test keeps its data and shaping in view, so F1 must never fire there.
	let text = "fn flush() {\n\tstore_rows();\n\tlet total = 1 + 1;\n}\nfn store_rows() {}";
	assert_eq!(lines(text), [3]);
	assert!(lines_of("tests.rs", text, "F1").is_empty());
}
