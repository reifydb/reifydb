// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::parse_date;
use crate::fragment::Fragment;

#[test]
fn test_basic() {
	let fragment = Fragment::testing("2024-03-15");
	let date = parse_date(fragment).unwrap();
	assert_eq!(date.to_string(), "2024-03-15");
}

#[test]
fn test_leap_year() {
	let fragment = Fragment::testing("2024-02-29");
	let date = parse_date(fragment).unwrap();
	assert_eq!(date.to_string(), "2024-02-29");
}

#[test]
fn test_boundaries() {
	let fragment = Fragment::testing("2000-01-01");
	let date = parse_date(fragment).unwrap();
	assert_eq!(date.to_string(), "2000-01-01");

	let fragment = Fragment::testing("2024-12-31");
	let date = parse_date(fragment).unwrap();
	assert_eq!(date.to_string(), "2024-12-31");
}

#[test]
fn test_invalid_format() {
	let fragment = Fragment::testing("2024-03");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_001");
}

#[test]
fn test_invalid_year() {
	let fragment = Fragment::testing("abcd-03-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_005");
}

#[test]
fn test_invalid_month() {
	let fragment = Fragment::testing("2024-invalid-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_006");
}

#[test]
fn test_invalid_day() {
	let fragment = Fragment::testing("2024-03-invalid");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_007");
}

#[test]
fn test_invalid_date_values() {
	let fragment = Fragment::testing("2024-13-32");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_012");
}

#[test]
fn test_four_digit_year() {
	let fragment = Fragment::testing("24-03-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_005");

	let fragment = Fragment::testing("024-03-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_005");

	let fragment = Fragment::testing("20240-03-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_005");

	let fragment = Fragment::testing("0024-03-15");
	let date = parse_date(fragment).unwrap();
	assert_eq!(date.to_string(), "0024-03-15");
}

#[test]
fn test_two_digit_month() {
	let fragment = Fragment::testing("2024-3-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_006");

	let fragment = Fragment::testing("2024-003-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_006");

	let fragment = Fragment::testing("2024-03-15");
	let date = parse_date(fragment).unwrap();
	assert_eq!(date.to_string(), "2024-03-15");

	let fragment = Fragment::testing("2024-0a-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_006");

	let fragment = Fragment::testing("2024- 3-15");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_006");
}

#[test]
fn test_two_digit_day() {
	let fragment = Fragment::testing("2024-03-5");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_007");

	let fragment = Fragment::testing("2024-03-015");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_007");

	let fragment = Fragment::testing("2024-03-05");
	let date = parse_date(fragment).unwrap();
	assert_eq!(date.to_string(), "2024-03-05");

	let fragment = Fragment::testing("2024-03-1a");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_007");

	let fragment = Fragment::testing("2024-03- 5");
	let err = parse_date(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_007");
}
