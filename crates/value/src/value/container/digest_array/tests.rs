// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::value::digest::tests::built;

#[test]
fn an_empty_row_is_the_none_slot() {
	let digest = built(10_000, &[1.0, 2.5, -4.0]);
	let array = digest_array([Some(&digest), None]);
	assert!(array.is_null(1));
	assert_eq!(array.null_count(), 1);
	assert!(is_defined(&array, 0));
	assert!(!is_defined(&array, 1));
	assert!(!is_defined(&array, 2));
	assert_eq!(get(&array, 0), Some(digest.clone()));
	assert_eq!(get(&array, 1), None);
	assert_eq!(get_value(&array, 0), Value::Digest(Box::new(digest)));
	assert_eq!(get_value(&array, 1), Value::none());
	assert_eq!(as_string(&array, 1), Value::none().to_string());
	assert_eq!(iter(&array).filter(Option::is_some).count(), 1);
}

#[test]
fn reorder_past_the_end_fails() {
	let error = varlen_array::reorder(&digest_array([Some(built(10_000, &[1.0]))]), &[4, 0]).unwrap_err();
	assert_eq!(error.diagnostic().message, "row index 4 out of range for a column of 1 rows");
}
