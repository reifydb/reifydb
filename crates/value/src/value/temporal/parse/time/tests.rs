// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::parse_time;
use crate::fragment::Fragment;

#[test]
fn test_basic() {
	let fragment = Fragment::testing("14:30:00");
	let time = parse_time(fragment).unwrap();
	assert_eq!(time.to_string(), "14:30:00.000000000");
}

#[test]
fn test_with_timezone_z() {
	let fragment = Fragment::testing("14:30:00Z");
	let time = parse_time(fragment).unwrap();
	assert_eq!(time.to_string(), "14:30:00.000000000");
}

#[test]
fn test_with_milliseconds() {
	let fragment = Fragment::testing("14:30:00.123");
	let time = parse_time(fragment).unwrap();
	assert_eq!(time.to_string(), "14:30:00.123000000");
}

#[test]
fn test_with_microseconds() {
	let fragment = Fragment::testing("14:30:00.123456");
	let time = parse_time(fragment).unwrap();
	assert_eq!(time.to_string(), "14:30:00.123456000");
}

#[test]
fn test_with_nanoseconds() {
	let fragment = Fragment::testing("14:30:00.123456789");
	let time = parse_time(fragment).unwrap();
	assert_eq!(time.to_string(), "14:30:00.123456789");
}

#[test]
fn test_with_utc_timezone() {
	let fragment = Fragment::testing("14:30:00Z");
	let time = parse_time(fragment).unwrap();
	assert_eq!(time.to_string(), "14:30:00.000000000");
}

#[test]
fn test_boundaries() {
	let fragment = Fragment::testing("00:00:00");
	let time = parse_time(fragment).unwrap();
	assert_eq!(time.to_string(), "00:00:00.000000000");

	let fragment = Fragment::testing("23:59:59");
	let time = parse_time(fragment).unwrap();
	assert_eq!(time.to_string(), "23:59:59.000000000");
}

#[test]
fn test_invalid_format() {
	let fragment = Fragment::testing("14:30");
	let err = parse_time(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_003");
}

#[test]
fn test_invalid_hour() {
	let fragment = Fragment::testing("invalid:30:00");
	let result = parse_time(fragment);
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_029");
}

#[test]
fn test_invalid_minute() {
	let fragment = Fragment::testing("14:invalid:00");
	let result = parse_time(fragment);
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_029");
}

#[test]
fn test_invalid_second() {
	let fragment = Fragment::testing("14:30:invalid");
	let result = parse_time(fragment);
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_029");
}

#[test]
fn test_invalid_time_values() {
	let fragment = Fragment::testing("25:70:80");
	let result = parse_time(fragment);
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_013");
}

#[test]
fn test_invalid_fractional_seconds() {
	let fragment = Fragment::testing("14:30:00.123.456");
	let result = parse_time(fragment);
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_011");
}

#[test]
fn test_lowercase_z_rejected() {
	let fragment = Fragment::testing("14:30:00z");
	let result = parse_time(fragment);
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_010");
}
