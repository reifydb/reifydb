// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::lines_of;

fn lines(text: &str) -> Vec<usize> {
	// Only F10 lines are kept, otherwise another rule firing on a snippet would hide a miss.
	lines_of("source.rs", text, "F10")
}

#[test]
fn a_free_question_breaks_f10_whatever_the_visibility() {
	// F10 has no exception by visibility, so a private or a public free question must never slip through.
	assert_eq!(lines("fn is_live(row: &Row) -> bool { true }"), [1]);
	assert_eq!(lines("pub fn is_live(row: &Row) -> bool { true }"), [1]);
	assert_eq!(lines("pub(crate) fn has_rows(table: &Table, floor: usize) -> bool { true }"), [1]);
}

#[test]
fn a_free_question_that_can_fail_breaks_f10() {
	// A fallible answer is still an answer, otherwise wrapping the bool in a result would be a way out.
	assert_eq!(lines("fn is_live(row: &Row) -> Result<bool, StoreError> { Ok(true) }"), [1]);
	assert_eq!(lines("fn is_live(row: &Row) -> io::Result<bool> { Ok(true) }"), [1]);
}

#[test]
fn a_method_passes_f10_with_every_kind_of_receiver() {
	// A question on its value is the shape the rule asks for, so no receiver form may ever be flagged.
	assert!(lines("impl Row { fn is_live(&self) -> bool { true } }").is_empty());
	assert!(lines("impl Row { fn is_live(self) -> bool { true } }").is_empty());
	assert!(lines("impl Row { fn is_live(&mut self, now: Instant) -> Result<bool, StoreError> { Ok(true) } }")
		.is_empty());
}

#[test]
fn a_question_inside_an_impl_without_a_receiver_breaks_f10() {
	// Sitting in an impl block is not enough, otherwise a free question hides by moving three lines down.
	assert_eq!(lines("impl Row { fn is_live(row: &Row) -> bool { true } }"), [1]);
	assert_eq!(lines("trait Check { fn is_valid(value: u8) -> bool; }"), [1]);
}

#[test]
fn a_trait_impl_method_passes_f10() {
	// The trait owns that signature, so the implementor must never be blamed for it.
	assert!(lines("impl Check for Row { fn is_valid(value: u8) -> bool { true } }").is_empty());
}

#[test]
fn a_function_with_a_foreign_calling_convention_passes_f10() {
	// The other side fixes that signature, so a breach there could never be repaired.
	assert!(lines("extern \"C\" fn is_ready(context: *mut Context) -> bool { true }").is_empty());
	assert!(lines("extern fn is_ready(context: *mut Context) -> bool { true }").is_empty());
	assert!(lines("unsafe extern \"C\" { fn is_tty(descriptor: i32) -> bool; }").is_empty());
	assert_eq!(lines("extern \"Rust\" fn is_ready(context: &Context) -> bool { true }"), [1]);
}

#[test]
fn a_question_with_no_argument_passes_f10() {
	// It asks about no value, so there is nothing it could be a method on and it must stay legal.
	assert!(lines("fn is_tracing() -> bool { true }").is_empty());
	assert!(lines("fn is_tracing() -> Result<bool, StoreError> { Ok(true) }").is_empty());
}

#[test]
fn a_function_that_returns_no_answer_passes_f10() {
	// Only bool and a result of bool are answers, otherwise every function with a bool somewhere is flagged.
	assert!(lines("fn find_row(table: &Table) -> Option<bool> { None }").is_empty());
	assert!(lines("fn read_flags(table: &Table) -> Vec<bool> { Vec::new() }").is_empty());
	assert!(lines("fn read_flag(table: &Table) -> &bool { &true }").is_empty());
	assert!(lines("fn read_count(table: &Table) -> Result<u8, bool> { Ok(0) }").is_empty());
	assert!(lines("fn read_flag(table: &Table) -> Outcome<bool> { Outcome(true) }").is_empty());
	assert!(lines("fn read_flag(table: &Table) -> Result<Option<bool>, StoreError> { Ok(None) }").is_empty());
	assert!(lines("fn read_flag(table: &Table) -> <Table>::bool { true }").is_empty());
	assert!(lines("fn read_flag(table: &Table) -> Result<<Table>::bool, StoreError> { Ok(true) }").is_empty());
	assert!(lines("fn write_row(table: &Table) {}").is_empty());
}

#[test]
fn a_free_question_nested_in_a_method_breaks_f10_on_its_own_line() {
	// The breach must point at the nested function, never at the method that holds it.
	assert_eq!(lines("impl Row {\n\tfn scan(&self) {\n\t\tfn is_live(row: &Row) -> bool { true }\n\t}\n}"), [3]);
}

#[test]
fn a_breach_points_at_the_line_of_the_function_name() {
	// An attribute above must never move the line, otherwise the report points at code that is not the name.
	assert_eq!(lines("#[inline]\nfn is_live(row: &Row) -> bool { true }"), [2]);
}

#[test]
fn a_free_question_in_a_test_file_breaks_f10() {
	// The rule holds in tests too, so a test path must never switch it off.
	assert_eq!(lines_of("tests.rs", "fn is_live(row: &Row) -> bool { true }", "F10"), [1]);
}
