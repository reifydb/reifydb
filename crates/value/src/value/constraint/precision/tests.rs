// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn precision_is_bounded_by_one_and_seventy_six() {
	assert_eq!(Precision::MAX.value(), 76);
	assert!(Precision::try_new(76).is_ok());
	assert!(Precision::try_new(1).is_ok());
	assert_eq!(Precision::try_new(77).unwrap_err().code, "NUMBER_006");
	assert_eq!(Precision::try_new(0).unwrap_err().code, "NUMBER_006");
}

#[test]
#[should_panic(expected = "precision must be between 1 and 76")]
fn new_panics_past_seventy_six() {
	Precision::new(77);
}
