// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::parse_datetime;
use crate::fragment::Fragment;

#[test]
fn test_basic() {
	let fragment = Fragment::testing("2024-03-15T14:30:00");
	let datetime = parse_datetime(fragment).unwrap();
	assert_eq!(datetime.to_string(), "2024-03-15T14:30:00.000000000Z");
}

#[test]
fn test_with_timezone_z() {
	let fragment = Fragment::testing("2024-03-15T14:30:00Z");
	let datetime = parse_datetime(fragment).unwrap();
	assert_eq!(datetime.to_string(), "2024-03-15T14:30:00.000000000Z");
}

#[test]
fn test_with_milliseconds() {
	let fragment = Fragment::testing("2024-03-15T14:30:00.123Z");
	let datetime = parse_datetime(fragment).unwrap();
	assert_eq!(datetime.to_string(), "2024-03-15T14:30:00.123000000Z");
}

#[test]
fn test_with_microseconds() {
	let fragment = Fragment::testing("2024-03-15T14:30:00.123456Z");
	let datetime = parse_datetime(fragment).unwrap();
	assert_eq!(datetime.to_string(), "2024-03-15T14:30:00.123456000Z");
}

#[test]
fn test_with_nanoseconds() {
	let fragment = Fragment::testing("2024-03-15T14:30:00.123456789Z");
	let datetime = parse_datetime(fragment).unwrap();
	assert_eq!(datetime.to_string(), "2024-03-15T14:30:00.123456789Z");
}

#[test]
fn test_leap_year() {
	let fragment = Fragment::testing("2024-02-29T00:00:00");
	let datetime = parse_datetime(fragment).unwrap();
	assert_eq!(datetime.to_string(), "2024-02-29T00:00:00.000000000Z");
}

#[test]
fn test_boundaries() {
	let fragment = Fragment::testing("2000-01-01T00:00:00");
	let datetime = parse_datetime(fragment).unwrap();
	assert_eq!(datetime.to_string(), "2000-01-01T00:00:00.000000000Z");

	let fragment = Fragment::testing("2024-12-31T23:59:59");
	let datetime = parse_datetime(fragment).unwrap();
	assert_eq!(datetime.to_string(), "2024-12-31T23:59:59.000000000Z");
}

#[test]
fn test_invalid_format() {
	let fragment = Fragment::testing("2024-03-15");
	let err = parse_datetime(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_002");
}

#[test]
fn test_invalid_date_format() {
	let fragment = Fragment::testing("2024-03T14:30:00");
	let err = parse_datetime(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_001");
}

#[test]
fn test_invalid_time_format() {
	let fragment = Fragment::testing("2024-03-15T14:30");
	let err = parse_datetime(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_003");
}

#[test]
fn test_invalid_year() {
	let fragment = Fragment::testing("invalid-03-15T14:30:00");
	let err = parse_datetime(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_005");
}

#[test]
fn test_invalid_date_values() {
	let fragment = Fragment::testing("2024-13-32T23:30:40");
	let err = parse_datetime(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_012");
}

#[test]
fn test_invalid_time_value() {
	let fragment = Fragment::testing("2024-09-09T30:70:80");
	let err = parse_datetime(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_013");
}

#[test]
fn test_invalid_fractional_seconds() {
	let fragment = Fragment::testing("2024-03-15T14:30:00.123.456");
	let err = parse_datetime(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_011");
}
