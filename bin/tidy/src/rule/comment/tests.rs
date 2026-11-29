// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::scan;
use crate::rule::position::Line;

fn lines(text: &str) -> Vec<(usize, usize)> {
	// Each comment is reported as its first and last line, otherwise a merged block cannot be told from two.
	scan(text).unwrap().comments.iter().map(|comment| (comment.line.number(), comment.last_line.number())).collect()
}

#[test]
fn comment_openers_inside_literals_are_not_comments() {
	// A string or a char holding slashes must never be read as a comment, otherwise every URL breaks C1.
	assert!(lines("fn url() { let host = \"http://host\"; }").is_empty());
	assert!(lines("fn url() { let host = r#\"/* not */ // not\"#; }").is_empty());
	assert!(lines("fn slash() { let first = '/'; let second = b'/'; }").is_empty());
}

#[test]
fn line_and_block_comments_are_found_with_their_lines() {
	// The line must be exact, otherwise a breach points at code that holds no comment.
	assert_eq!(lines("fn first() {}\n// note\nfn second() {}"), [(2, 2)]);
	assert_eq!(lines("fn first() {}\n/* note\nmore */\nfn second() {}"), [(2, 3)]);
	assert_eq!(lines("fn first() {} // note"), [(1, 1)]);
}

#[test]
fn a_nested_block_comment_ends_at_its_outer_closer() {
	// Stopping at the first closer would report the tail of the comment as a second comment or as code.
	assert_eq!(lines("/* outer /* inner */ still */ fn first() {}"), [(1, 1)]);
	assert_eq!(lines("/* one */ fn first() {} /* two */"), [(1, 1), (1, 1)]);
	assert_eq!(lines("/* outer /* inner */\nstill */ fn first() {}"), [(1, 2)]);
}

#[test]
fn doc_comments_are_tokens_and_never_listed_here() {
	// A doc comment reaches the rules as an attribute, so listing it here too would report it twice.
	assert!(lines("/// Doc.\nfn first() {}").is_empty());
	assert!(lines("//! Doc.\nfn first() {}").is_empty());
	assert!(lines("/** Doc. */\nfn first() {}").is_empty());
}

#[test]
fn lines_directly_under_each_other_form_one_comment() {
	// The rules judge a comment as a whole, so adjacent lines must never arrive as separate one-liners.
	assert_eq!(lines("// one\n// two\n// three\nfn first() {}"), [(1, 3)]);
}

#[test]
fn a_blank_line_splits_the_block_but_keeps_the_link() {
	// The license check reads one block while the length check reads the linked run, so both must be kept.
	let found = scan("// one\n\n// two\nfn first() {}").unwrap();
	let links: Vec<(usize, bool)> =
		found.comments.iter().map(|comment| (comment.line.number(), comment.joins_previous)).collect();
	assert_eq!(links, [(1, false), (3, true)]);
}

#[test]
fn a_trailing_comment_stands_alone() {
	// It belongs to the code on its line, so it must never merge with or link to the comment below it.
	let found = scan("fn first() {\n\tlet rows = 0; // sorted\n\t// next\n\tlet more = 0;\n}").unwrap();
	let shape: Vec<(usize, bool, bool)> = found
		.comments
		.iter()
		.map(|comment| (comment.line.number(), comment.trailing, comment.joins_previous))
		.collect();
	assert_eq!(shape, [(2, true, false), (3, false, false)]);
}

#[test]
fn code_between_two_comments_breaks_the_link() {
	// Only comments with no code between them are one thought; linking across code would merge unrelated notes.
	let found = scan("// one\nfn first() {}\n// two\nfn second() {}").unwrap();
	assert!(found.comments.iter().all(|comment| !comment.joins_previous));
}

#[test]
fn only_a_comment_before_the_first_code_is_leading() {
	// The license exemption hangs on this flag, so a comment after code must never carry it.
	let found = scan("// head\n\n// also head\nfn first() {}\n// tail").unwrap();
	let leading: Vec<bool> = found.comments.iter().map(|comment| comment.leading).collect();
	assert_eq!(leading, [true, true, false]);
}

#[test]
fn a_comment_knows_the_line_of_the_code_after_it() {
	// The safety window is measured from that line, so it must be the next code line, never the comment's own.
	let found = scan("// one\n\n\nfn first() {}\n// tail").unwrap();
	let next: Vec<Option<usize>> =
		found.comments.iter().map(|comment| comment.next_line.map(Line::number)).collect();
	assert_eq!(next, [Some(4), None]);
}

#[test]
fn every_unsafe_keyword_is_listed_by_line() {
	// A safety comment is only exempt next to one of these lines, so a missed keyword flags a required comment.
	let found = scan("unsafe fn first() {}\nfn second() {\n\tunsafe { first() }\n}\nfn unsafe_name() {}").unwrap();
	let lines: Vec<usize> = found.unsafe_lines.iter().copied().map(Line::number).collect();
	assert_eq!(lines, [1, 3]);
}

#[test]
fn a_comment_after_a_wide_character_keeps_its_place() {
	// Columns count characters while the text is sliced by bytes, so mixing them would cut a comment in half.
	let found = scan("fn first() { let name = \"äöü\"; } // note").unwrap();
	assert_eq!(found.comments.len(), 1);
	assert_eq!(found.comments[0].text, "// note");
}

fn strings(text: &str) -> Vec<(usize, String)> {
	// Each string is reported with its line, otherwise a breach would point at the wrong literal.
	scan(text).unwrap().strings.iter().map(|string| (string.line.number(), string.text.clone())).collect()
}

#[test]
fn string_literals_are_listed_with_their_value_and_line() {
	// The value is kept, never the source spelling, otherwise an escape would glue two words into one.
	assert_eq!(strings("fn first() {\n\tlet text = \"one\\ntwo\";\n}"), [(2, "one\ntwo".to_string())]);
	assert_eq!(strings("fn first() { let text = r#\"raw \"text\"\"#; }"), [(1, "raw \"text\"".to_string())]);
	assert_eq!(strings("fn first() { let text = b\"bytes\"; }"), [(1, "bytes".to_string())]);
}

#[test]
fn a_string_inside_a_macro_call_is_listed() {
	// Messages are built by macros, so a list that stops at a macro would miss nearly all of them.
	assert_eq!(strings("fn first() {\n\tpanic!(\"failed: {}\", reason);\n}"), [(2, "failed: {}".to_string())]);
}

#[test]
fn chars_and_numbers_are_not_strings() {
	// Only text can hold a word, so listing other literals would feed the word rules noise.
	assert!(strings("fn first() { let letter = 'a'; let byte = b'a'; let count = 12; let ratio = 1.5; }")
		.is_empty());
}

#[test]
fn a_doc_comment_is_listed_as_a_string() {
	// A doc comment reaches the rules only as a token, so dropping it here would hide its words from them.
	assert_eq!(strings("/// Doc.\nfn first() {}"), [(1, " Doc.".to_string())]);
}

#[test]
fn a_string_over_several_lines_is_listed_at_its_first_line() {
	// A breach must point where the literal opens, otherwise it lands on a line that may hold no quote at all.
	assert_eq!(strings("fn first() {\n\tlet text = \"one\ntwo\";\n}"), [(2, "one\ntwo".to_string())]);
}
