// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use crate::rule::{check, tests::rules};

#[test]
fn a_struct_with_open_and_private_fields_breaks_d2() {
	// A field open to the crate can be set from anywhere in it, so it must count as open like a pub one.
	assert_eq!(rules("pub struct Page { pub rows: Vec<Row>, count: usize }"), ["D2"]);
	assert_eq!(rules("pub struct Page { pub(crate) rows: Vec<Row>, count: usize }"), ["D2"]);
	assert_eq!(rules("pub struct Page { pub rows: Vec<Row>, pub(crate) slot: usize, count: usize }"), ["D2"]);
}

#[test]
fn a_struct_that_is_all_open_or_all_private_passes_d2() {
	// Both kinds the guide allows must never be flagged, and two open levels are not a mix.
	assert!(rules("pub struct Page { rows: Vec<Row>, count: usize }").is_empty());
	assert!(rules("pub struct TableDef { pub name: String, pub columns: Vec<ColumnDef> }").is_empty());
	assert!(rules("pub struct TableDef { pub(crate) name: String, pub(crate) slot: usize }").is_empty());
	assert!(rules("pub struct TableDef { pub name: String, pub(crate) slot: usize }").is_empty());
	assert!(rules("pub struct Marker;").is_empty());
}

#[test]
fn a_tuple_struct_is_held_to_d2_like_a_named_one() {
	// Unnamed fields carry their own visibility, so skipping them leaves a half-open struct unseen.
	assert_eq!(rules("pub struct Span(pub u32, u32);"), ["D2"]);
	assert!(rules("pub struct Span(pub u32, pub u32);").is_empty());
	assert!(rules("pub struct Count(u64);").is_empty());
}

#[test]
fn a_restricted_field_counts_as_open() {
	// M4 already flags the marker; D2 must still see the mix, otherwise fixing M4 uncovers a new breach.
	assert_eq!(rules("pub struct Page { pub(super) rows: Vec<Row>, count: usize }"), ["M4", "D2"]);
}

#[test]
fn a_d2_breach_names_the_line_of_the_struct() {
	// The report must point at the struct, never at the file start or at one of its fields.
	let found = check(
		Path::new("source.rs"),
		"struct First { rows: usize }\n\npub struct Page {\n\tpub rows: usize,\n\tcount: usize,\n}",
	)
	.unwrap();
	assert_eq!(found.len(), 1);
	assert_eq!((found[0].rule, found[0].line.number()), ("D2", 3));
}
