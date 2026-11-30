// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_parse_decimal_integer() {
	let decimal = parse_decimal(Fragment::testing("123")).unwrap();
	assert_eq!(decimal.to_string(), "123");
}

#[test]
fn test_parse_decimal_with_fractional() {
	let decimal = parse_decimal(Fragment::testing("123.45")).unwrap();
	assert_eq!(decimal.to_string(), "123.45");
}

#[test]
fn test_parse_decimal_with_underscores() {
	let decimal = parse_decimal(Fragment::testing("1_234.56")).unwrap();
	assert_eq!(decimal.to_string(), "1234.56");
}

#[test]
fn test_parse_decimal_negative() {
	let decimal = parse_decimal(Fragment::testing("-123.45")).unwrap();
	assert_eq!(decimal.to_string(), "-123.45");
}

#[test]
fn test_parse_decimal_empty() {
	assert!(parse_decimal(Fragment::testing("")).is_err());
}

#[test]
fn test_parse_decimal_invalid() {
	assert!(parse_decimal(Fragment::testing("not_a_number")).is_err());
}

#[test]
fn test_parse_decimal_scientific_notation() {
	let decimal = parse_decimal(Fragment::testing("1.23e2")).unwrap();
	assert_eq!(decimal.to_string(), "123");
}

#[test]
fn parse_keeps_the_literal_scale_and_rejects_seventy_seven_digits() {
	let decimal = parse_decimal(Fragment::testing(" 1_000.50 ")).unwrap();
	assert_eq!((decimal.to_string(), decimal.scale()), ("1000.50".to_string(), 2));
	let error = parse_decimal(Fragment::testing("9".repeat(77))).unwrap_err();
	assert_eq!(error.code, "NUMBER_002");
}
