// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::parse_file;

use super::{Kind, Name, Shape, Words, collect, split_text, split_words};

fn names(text: &str) -> Vec<Name> {
	// The text must parse, otherwise an empty list would pass every "is not collected" assertion for nothing.
	collect(&parse_file(text).unwrap())
}

fn texts(text: &str) -> Vec<String> {
	// Only the spelling is kept, for the assertions that are about which names are found at all.
	names(text).into_iter().map(|name| name.text).collect()
}

fn shapes(text: &str) -> Vec<(String, Shape)> {
	// The shape is paired with its name, otherwise a swapped order would still compare equal.
	names(text).into_iter().map(|name| (name.text, name.shape)).collect()
}

fn indexes(text: &str) -> Vec<String> {
	// Only the names marked as a free index are kept, so a mark on the wrong half shows up by name.
	names(text).into_iter().filter(|name| name.index).map(|name| name.text).collect()
}

fn spellings(words: Words) -> Vec<String> {
	// Only the spelling is compared, otherwise the test would need to reach inside a word.
	words.iter().map(|word| word.as_str().to_string()).collect()
}

fn pair(text: &str, shape: Shape) -> (String, Shape) {
	// Builds the expected side with an owned name, since the walk hands back owned text.
	(text.to_string(), shape)
}

#[test]
fn a_name_is_cut_at_underscores_and_capitals() {
	// Every rule matches whole words, so a wrong cut either hides a banned word or invents one.
	assert_eq!(spellings(split_words("row_count")), ["row", "count"]);
	assert_eq!(spellings(split_words("RowCount")), ["row", "count"]);
	assert_eq!(spellings(split_words("ROWS_MAX")), ["rows", "max"]);
	assert_eq!(spellings(split_words("HTTPServer")), ["http", "server"]);
	assert_eq!(spellings(split_words("_unused")), ["unused"]);
	assert_eq!(spellings(split_words("column")), ["column"]);
}

#[test]
fn digits_at_the_end_of_a_word_are_dropped() {
	// A digit must never hide an abbreviation, while a word made of digits alone is no word at all.
	assert_eq!(spellings(split_words("txn1")), ["txn"]);
	assert_eq!(spellings(split_words("in_txn22_scope")), ["in", "txn", "scope"]);
	assert_eq!(spellings(split_words("x86_64")), ["x"]);
	assert_eq!(spellings(split_words("Utf8Text")), ["utf", "text"]);
}

#[test]
fn every_kind_of_declaration_is_collected() {
	// A kind left out of the walk is a kind no name rule can ever see.
	let text = "mod store {}\nstruct Row { key: Key }\nenum Kind { Plain, Wide { size: usize } }\nunion Slot { raw: u8 \
	            }\ntrait Scan { type Item; const ROWS: usize; fn scan(&self, limit: usize); }\ntype Rows = Vec<Row>;\nconst \
	            MAX: usize = 1;\nstatic NAME: &str = \"\";\nimpl Row { const WIDTH: usize = 1; fn read<T, const N: usize>(&self, \
	            source: T) { let found = 1; let run = |each| each; if let Some(inner) = found {} } }";
	let found: Vec<(String, Kind)> = names(text).into_iter().map(|name| (name.text, name.kind)).collect();
	let expected = [
		("store", Kind::Module),
		("Row", Kind::Other),
		("key", Kind::Value),
		("Kind", Kind::Other),
		("Plain", Kind::Other),
		("Wide", Kind::Other),
		("size", Kind::Value),
		("Slot", Kind::Other),
		("raw", Kind::Value),
		("Scan", Kind::Other),
		("Item", Kind::Other),
		("ROWS", Kind::Value),
		("scan", Kind::Function),
		("limit", Kind::Value),
		("Rows", Kind::Other),
		("MAX", Kind::Value),
		("NAME", Kind::Value),
		("WIDTH", Kind::Value),
		("read", Kind::Function),
		("T", Kind::Generic),
		("N", Kind::Generic),
		("source", Kind::Value),
		("found", Kind::Value),
		("run", Kind::Value),
		("each", Kind::Value),
		("inner", Kind::Value),
	];
	let expected: Vec<(String, Kind)> = expected.iter().map(|(text, kind)| (text.to_string(), *kind)).collect();
	assert_eq!(found, expected);
}

#[test]
fn a_use_of_a_name_is_never_collected() {
	// Only a declaration is ours to rename, so a call into another crate must never be judged.
	assert_eq!(texts("fn run() { let row = ctx.max_by_key(tmp); other::lookup_row(row); }"), ["run", "row"]);
}

#[test]
fn a_capitalised_pattern_is_a_variant_and_not_a_binding() {
	// A bare variant in a match arm parses like a binding, so reading it as one would judge names we only use.
	assert_eq!(texts("fn run(kind: Kind) { match kind { Plain => {} other => {} } }"), ["run", "kind", "other"]);
}

#[test]
fn a_raw_name_loses_its_prefix() {
	// The prefix is syntax, so keeping it would turn every raw name into a word nobody wrote.
	assert_eq!(texts("fn run() { let r#type = 1; }"), ["run", "type"]);
}

#[test]
fn a_trait_impl_method_keeps_its_arguments_and_loses_its_name() {
	// The trait owns the method name while the arguments are ours, so only the name may be skipped.
	let text = "impl Store for Disk { fn lookup_row(&self, ctx: &Context) { let tmp = 1; } }";
	assert_eq!(texts(text), ["ctx", "tmp"]);
	assert_eq!(texts("impl Disk { fn lookup_row(&self, ctx: &Context) {} }"), ["lookup_row", "ctx"]);
	assert_eq!(texts("trait Store { fn lookup_row(&self, ctx: &Context); }"), ["Store", "lookup_row", "ctx"]);
}

#[test]
fn the_trait_impl_exemption_ends_with_its_block() {
	// It must never leak into the next impl, otherwise one trait impl frees every method below it.
	let text = "impl Store for Disk { fn read(&self) {} }\nimpl Disk { fn lookup_row(&self) {} }";
	assert_eq!(texts(text), ["lookup_row"]);
	let text =
		"impl Disk { fn outer(&self) { impl Store for Disk { fn read(&self) {} } } fn lookup_row(&self) {} }";
	assert_eq!(texts(text), ["outer", "lookup_row"]);
	let text = "impl Store for Disk { fn read(&self) { impl Disk { fn lookup_row(&self) {} } } fn scan(&self) {} }";
	assert_eq!(texts(text), ["lookup_row"]);
}

#[test]
fn a_foreign_declaration_is_never_collected() {
	// A name inside an extern block belongs to the other side of the boundary and cannot be renamed here.
	assert!(texts("extern \"C\" { fn lookup_ctx(ptr: *mut u8); static ERR_NUM: u8; }").is_empty());
}

#[test]
fn a_function_carries_the_outermost_type_it_returns() {
	// The lookup verbs promise what the caller handles first, so a wrapped Option must never count as one.
	let text = "fn first() -> Option<Row> {}\nfn second() -> Result<Option<Row>> {}\nfn third() -> bool {}\nfn fourth() \
	            {}\nfn fifth() -> std::option::Option<Row> {}";
	let expected = [
		pair("first", Shape::Option),
		pair("second", Shape::Other),
		pair("third", Shape::Bool),
		pair("fourth", Shape::Other),
		pair("fifth", Shape::Option),
	];
	assert_eq!(shapes(text), expected);
}

#[test]
fn a_value_carries_the_type_written_for_it() {
	// The boolean rule fires on a written bool only, so every place a type can be written must be read.
	let text = "struct Row { wide: bool, size: usize }\nconst ARMED: bool = true;\nstatic LIVE: bool = true;\nimpl Row { \
	            const OPEN: bool = true; }\nfn run(armed: bool, rows: usize) { let done: bool = true; let count: usize = 1; \
	            let check = |fresh: bool| fresh; }";
	let expected = [
		pair("Row", Shape::Other),
		pair("wide", Shape::Bool),
		pair("size", Shape::Other),
		pair("ARMED", Shape::Bool),
		pair("LIVE", Shape::Bool),
		pair("OPEN", Shape::Bool),
		pair("run", Shape::Other),
		pair("armed", Shape::Bool),
		pair("rows", Shape::Other),
		pair("done", Shape::Bool),
		pair("count", Shape::Other),
		pair("check", Shape::Unwritten),
		pair("fresh", Shape::Bool),
	];
	assert_eq!(shapes(text), expected);
}

#[test]
fn a_binding_with_no_type_is_unwritten_and_a_written_type_ends_with_its_pattern() {
	// The written type must never leak into the next binding, otherwise one typed let types the whole body.
	let text = "fn run() { let done: bool = true; let next = 1; let (left, right): (bool, bool) = both(); for each in \
	            rows {} }";
	let expected = [
		pair("run", Shape::Other),
		pair("done", Shape::Bool),
		pair("next", Shape::Unwritten),
		pair("left", Shape::Other),
		pair("right", Shape::Other),
		pair("each", Shape::Unwritten),
	];
	assert_eq!(shapes(text), expected);
}

#[test]
fn the_index_of_a_loop_over_a_range_is_marked() {
	// The guide frees the index in every spelling of a range, and nothing else a loop may bind.
	assert_eq!(indexes("fn run() { for i in 0..9 {} }"), ["i"]);
	assert_eq!(indexes("fn run() { for i in 0..=9 {} }"), ["i"]);
	assert_eq!(indexes("fn run() { for i in (0..9).rev() {} }"), ["i"]);
	assert_eq!(indexes("fn run() { for i in (0..9).step_by(2).rev() {} }"), ["i"]);
	assert!(indexes("fn run() { for r in rows {} }").is_empty());
	assert!(indexes("fn run() { for r in rows.iter().rev() {} }").is_empty());
	assert!(indexes("fn run() { for r in (0..9).map(read) {} }").is_empty());
}

#[test]
fn the_index_half_of_enumerate_is_marked_and_the_other_half_is_not() {
	// Only the first half is the index, so marking the item too would free every one-letter row.
	assert_eq!(indexes("fn run() { for (i, r) in rows.iter().enumerate() {} }"), ["i"]);
	assert_eq!(indexes("fn run() { for (i, r) in rows.iter().enumerate().skip(1) {} }"), ["i"]);
	assert!(indexes("fn run() { for (i, r) in rows.iter().zip(keys) {} }").is_empty());
	assert!(indexes("fn run() { for i in rows.iter().enumerate() {} }").is_empty());
}

#[test]
fn a_closure_that_reads_enumerate_has_its_index_marked() {
	// The same index reaches a closure in a chain, so the spelling must never decide whether it is free.
	assert_eq!(indexes("fn run() { rows.iter().enumerate().map(|(i, r)| i); }"), ["i"]);
	assert_eq!(
		indexes("fn run() { rows.iter().enumerate().filter(|&(i, r)| i > 0).map(|(j, r)| j); }"),
		["i", "j"]
	);
	assert_eq!(indexes("fn run() { rows.iter().enumerate().for_each(|(i, r): (usize, &Row)| {}); }"), ["i"]);
	assert!(indexes("fn run() { rows.iter().map(|(i, r)| i); }").is_empty());
	assert!(indexes("fn run() { rows.iter().enumerate().map(|p| p); }").is_empty());
}

#[test]
fn a_name_carries_the_line_it_is_declared_on() {
	// A breach must point at the declaration, so the line of the name itself is kept, not of its item.
	let found: Vec<(String, usize)> = names("#[inline]\nfn run(\n\tfirst: usize,\n) {\n\tlet second = 1;\n}")
		.into_iter()
		.map(|name| (name.text, name.line.number()))
		.collect();
	let expected = [("run", 2), ("first", 3), ("second", 5)];
	let expected: Vec<(String, usize)> = expected.iter().map(|(text, line)| (text.to_string(), *line)).collect();
	assert_eq!(found, expected);
}

#[test]
fn a_name_declared_inside_a_constant_or_a_pattern_is_collected() {
	// The walk must go on below every name it records, otherwise a block in an initialiser hides its locals.
	assert_eq!(texts("const MAX: usize = { let inner = 1; inner };"), ["MAX", "inner"]);
	assert_eq!(texts("static MAX: usize = { let inner = 1; inner };"), ["MAX", "inner"]);
	assert_eq!(texts("impl Row { const MAX: usize = { let inner = 1; inner }; }"), ["MAX", "inner"]);
	assert_eq!(texts("trait Rows { const MAX: usize = { let inner = 1; inner }; }"), ["Rows", "MAX", "inner"]);
	assert_eq!(texts("fn run() { let whole @ Some(inner) = read(); }"), ["run", "whole", "inner"]);
}

#[test]
fn a_binding_inside_a_typed_pattern_does_not_take_the_type_of_the_whole() {
	// The written type belongs to the whole pattern, so a field bound out of an Option is not an Option.
	let expected = [pair("run", Shape::Other), pair("inner", Shape::Other), pair("flag", Shape::Other)];
	assert_eq!(shapes("fn run(Wrap(inner): Option<Wrap>, Wrap(flag): bool) {}"), expected);
}

#[test]
fn text_is_cut_into_the_same_words_as_a_name() {
	// Names and text must share one cutter, otherwise a word banned in a name passes in a message.
	assert_eq!(spellings(split_text("IS NOT SET, non-set")), ["is", "not", "set", "non", "set"]);
	assert_eq!(
		spellings(split_text("call parse_row or ParseRow2")),
		["call", "parse", "row", "or", "parse", "row"]
	);
	assert!(spellings(split_text(" -- ... ")).is_empty());
}
