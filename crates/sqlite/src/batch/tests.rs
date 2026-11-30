// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::values_placeholders;

#[test]
fn one_row_one_column_is_a_single_placeholder() {
	assert_eq!(values_placeholders(1, 1), "(?1)");
}

#[test]
fn one_row_three_columns_numbers_left_to_right() {
	assert_eq!(values_placeholders(1, 3), "(?1,?2,?3)");
}

#[test]
fn three_rows_two_columns_numbers_contiguously_across_rows() {
	assert_eq!(values_placeholders(3, 2), "(?1,?2),(?3,?4),(?5,?6)");
}

#[test]
fn zero_rows_is_empty() {
	assert_eq!(values_placeholders(0, 3), "");
}
