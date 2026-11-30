// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::sumtype_from_bytes;
use crate::store::sumtype::shape::sumtype;

#[test]
fn a_sumtype_row_with_an_unknown_kind_is_corrupt() {
	let mut row = sumtype::allocate();
	sumtype::set_name(&mut row, "phantom");
	sumtype::set_variants_json(&mut row, "[]");
	sumtype::set_kind(&mut row, 2);
	let diagnostic = sumtype_from_bytes(&row.freeze()).unwrap_err().diagnostic();
	assert_eq!(diagnostic.code, "CA_135");
	assert!(diagnostic.message.contains("unknown kind 2"), "{}", diagnostic.message);
}

#[test]
fn a_sumtype_row_with_unreadable_variants_is_corrupt() {
	let mut row = sumtype::allocate();
	sumtype::set_name(&mut row, "phantom");
	sumtype::set_variants_json(&mut row, "not json");
	sumtype::set_kind(&mut row, 0);
	let diagnostic = sumtype_from_bytes(&row.freeze()).unwrap_err().diagnostic();
	assert_eq!(diagnostic.code, "CA_135");
}
