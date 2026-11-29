// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::{check, tests::rules};

#[test]
fn a_raw_integer_identifier_argument_breaks_d3() {
	// Two raw ids of one type can be swapped and still compile, so each must be flagged.
	assert_eq!(rules("fn scan(table_id: u64) {}"), ["D3"]);
	assert_eq!(rules("fn scan(id: i32) {}"), ["D3"]);
	assert_eq!(rules("fn scan(mut column_id: usize) {}"), ["D3"]);
	assert!(rules("fn scan(table: TableId) {}").is_empty());
}

#[test]
fn only_the_word_id_is_matched() {
	// A plain word that ends in the letters id must never be reported as an identifier.
	assert!(rules("fn mark(valid: u8, grid: u32, uuid: u128) {}").is_empty());
	assert!(rules("fn mark(idle: u8, identity: u64) {}").is_empty());
}

#[test]
fn an_integer_inside_a_wrapper_still_breaks_d3() {
	// Without looking inside the type, Option or a reference becomes the way around the rule.
	assert_eq!(rules("fn scan(parent_id: Option<u64>) {}"), ["D3"]);
	assert_eq!(rules("fn scan(table_id: &u32) {}"), ["D3"]);
	assert_eq!(rules("fn scan(owner_id: Vec<usize>) {}"), ["D3"]);
	assert!(rules("fn scan(parent_id: Option<TableId>) {}").is_empty());
}

#[test]
fn a_type_that_is_not_an_integer_passes_d3() {
	// The rule names raw integers only; a float or a string id must never be flagged.
	assert!(rules("fn scan(table_id: f64, column_id: String, row_id: &str) {}").is_empty());
}

#[test]
fn a_named_field_breaks_d3_in_a_struct_and_in_an_enum_variant() {
	// A field holds the value as long as an argument does, so skipping fields leaves most raw ids unseen.
	assert_eq!(rules("struct Row { table_id: u64 }"), ["D3"]);
	assert_eq!(rules("enum CatalogError { TableMissing { table_id: u64 } }"), ["D3"]);
	assert_eq!(rules("#[repr(C)] pub struct ContextWire { pub flow_id: u64 }"), ["D3"]);
	assert!(rules("struct TableId(u64);").is_empty());
	assert!(rules("enum CatalogError { TableMissing(u64) }").is_empty());
}

#[test]
fn extern_c_functions_are_exempt_from_d3() {
	// The ABI demands raw values there, and the exemption must never widen to another ABI.
	assert!(rules("extern \"C\" fn hook(table_id: u64) {}").is_empty());
	assert!(rules("extern \"C\" { fn hook(table_id: u64); }").is_empty());
	assert!(rules("extern fn hook(table_id: u64) {}").is_empty());
	assert_eq!(rules("extern \"Rust\" fn hook(table_id: u64) {}"), ["D3"]);
	assert_eq!(rules("extern \"Rust\" { fn hook(table_id: u64); }"), ["D3"]);
}

#[test]
fn a_trait_owns_its_arguments_and_its_impls_are_not_flagged_again() {
	// Flagging the impl copies would report a breach no implementor can fix.
	assert_eq!(rules("trait Find { fn scan(&self, table_id: u64); }"), ["D3"]);
	assert!(rules("impl Find for Store { fn scan(&self, table_id: u64) {} }").is_empty());
}

#[test]
fn the_trait_exemption_ends_at_the_method_signature_and_at_the_impl_block() {
	// Otherwise a trait impl becomes a hiding place for every function written inside or after it.
	assert_eq!(rules("impl Find for Store { fn scan(&self) { fn inner(table_id: u64) {} } }"), ["D3"]);
	assert_eq!(
		rules("impl Find for Store { fn scan(&self) {} } impl Store { fn get(&self, table_id: u64) {} }"),
		["D3"]
	);
}

#[test]
fn locals_and_closure_arguments_pass_d3() {
	// The rule covers signatures and fields only; a local never crosses a call where it could be swapped.
	assert!(rules("fn scan() { let table_id: u64 = 0; let find = |column_id: u64| column_id; }").is_empty());
}

#[test]
fn every_raw_identifier_is_reported_on_its_own_line() {
	// One breach per struct would hide how many ids the sweep has to type.
	let found =
		check(Path::new("source.rs"), "struct Row {\n\ttable_id: u64,\n\tname: String,\n\tcolumn_id: u64,\n}")
			.unwrap();
	let lines: Vec<(&str, usize)> = found.iter().map(|breach| (breach.rule, breach.line.number())).collect();
	assert_eq!(lines, [("D3", 2), ("D3", 4)]);
}

#[test]
fn a_trait_impl_nested_in_a_method_does_not_exempt_the_methods_after_it() {
	// The outer owner must be restored after a nested impl, otherwise the rest of the outer block goes unchecked.
	let text = "impl Store { fn open(&self) { impl Find for Store {} } fn get(&self, table_id: u64) {} }";
	assert_eq!(rules(text), ["D3"]);
}
