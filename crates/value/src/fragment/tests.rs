// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use postcard::{from_bytes, to_allocvec};

use super::*;

fn internal_text(fragment: &Fragment) -> &Arc<str> {
	match fragment {
		Fragment::Internal {
			text,
		} => text,
		other => panic!("expected Internal fragment, got {other:?}"),
	}
}

fn statement_text(fragment: &Fragment) -> &Arc<str> {
	match fragment {
		Fragment::Statement {
			text,
			..
		} => text,
		other => panic!("expected Statement fragment, got {other:?}"),
	}
}

#[test]
fn two_internal_constructions_share_storage() {
	let a = Fragment::internal("price_share_test_a");
	let b = Fragment::internal("price_share_test_a");
	assert!(Arc::ptr_eq(internal_text(&a), internal_text(&b)));
}

#[test]
fn deserialize_internal_shares_storage_with_construction() {
	let constructed = Fragment::internal("vwap_share_test");
	let bytes = to_allocvec(&constructed).unwrap();
	let decoded: Fragment = from_bytes(&bytes).unwrap();
	assert_eq!(constructed, decoded);
	assert!(Arc::ptr_eq(internal_text(&constructed), internal_text(&decoded)));
}

#[test]
fn statement_text_is_not_interned() {
	let a = Fragment::statement("select arbitrary rql text", 1, 0);
	let b = Fragment::statement("select arbitrary rql text", 1, 0);
	assert!(!Arc::ptr_eq(statement_text(&a), statement_text(&b)));

	let bytes = to_allocvec(&a).unwrap();
	let decoded_one: Fragment = from_bytes(&bytes).unwrap();
	let decoded_two: Fragment = from_bytes(&bytes).unwrap();
	assert!(!Arc::ptr_eq(statement_text(&decoded_one), statement_text(&decoded_two)));
}

#[test]
fn round_trip_preserves_value_for_each_variant() {
	let variants = [
		Fragment::None,
		Fragment::statement("from foo map { a }", 7, 3),
		Fragment::internal("round_trip_internal"),
	];
	for variant in variants {
		let bytes = to_allocvec(&variant).unwrap();
		let decoded: Fragment = from_bytes(&bytes).unwrap();
		assert_eq!(variant, decoded);
	}
}

#[test]
fn round_trip_preserves_statement_line_and_column() {
	let original = Fragment::statement("xy", 42, 99);
	let bytes = to_allocvec(&original).unwrap();
	let decoded: Fragment = from_bytes(&bytes).unwrap();
	assert_eq!(decoded.line(), StatementLine(42));
	assert_eq!(decoded.column(), StatementColumn(99));
	assert_eq!(decoded.text(), "xy");
}
