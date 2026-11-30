// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_valid_true() {
	assert_eq!(parse_bool(Fragment::testing("true")), Ok(true));
}

#[test]
fn test_valid_false() {
	assert_eq!(parse_bool(Fragment::testing("false")), Ok(false));
}

#[test]
fn test_valid_true_with_spaces() {
	assert_eq!(parse_bool(Fragment::testing("  true  ")), Ok(true));
}

#[test]
fn test_valid_false_with_spaces() {
	assert_eq!(parse_bool(Fragment::testing("  false  ")), Ok(false));
}

#[test]
fn test_case_mismatch_true() {
	assert_eq!(parse_bool(Fragment::testing("True")), Ok(true));
	assert_eq!(parse_bool(Fragment::testing("TRUE")), Ok(true));
	assert_eq!(parse_bool(Fragment::testing("tRuE")), Ok(true));
}

#[test]
fn test_case_mismatch_false() {
	assert_eq!(parse_bool(Fragment::testing("False")), Ok(false));
	assert_eq!(parse_bool(Fragment::testing("FALSE")), Ok(false));
	assert_eq!(parse_bool(Fragment::testing("fAlSe")), Ok(false));
}

#[test]
fn test_valid_numeric_boolean() {
	assert_eq!(parse_bool(Fragment::testing("1")), Ok(true));
	assert_eq!(parse_bool(Fragment::testing("0")), Ok(false));
	assert_eq!(parse_bool(Fragment::testing("1.0")), Ok(true));
	assert_eq!(parse_bool(Fragment::testing("0.0")), Ok(false));
}

#[test]
fn test_invalid_numeric_boolean() {
	assert!(parse_bool(Fragment::testing("2")).is_err());
	assert!(parse_bool(Fragment::testing("1.5")).is_err());
	assert!(parse_bool(Fragment::testing("0.5")).is_err());
	assert!(parse_bool(Fragment::testing("-1")).is_err());
	assert!(parse_bool(Fragment::testing("100")).is_err());
}

#[test]
fn test_empty_boolean_value() {
	assert!(parse_bool(Fragment::testing("")).is_err());
	assert!(parse_bool(Fragment::testing("   ")).is_err());
}

#[test]
fn test_ambiguous_boolean_value() {
	assert!(parse_bool(Fragment::testing("yes")).is_err());
	assert!(parse_bool(Fragment::testing("no")).is_err());
	assert!(parse_bool(Fragment::testing("y")).is_err());
	assert!(parse_bool(Fragment::testing("n")).is_err());
	assert!(parse_bool(Fragment::testing("on")).is_err());
	assert!(parse_bool(Fragment::testing("off")).is_err());
	assert!(parse_bool(Fragment::testing("t")).is_err());
	assert!(parse_bool(Fragment::testing("f")).is_err());
}

#[test]
fn test_invalid_boolean_format() {
	assert!(parse_bool(Fragment::testing("invalid")).is_err());
	assert!(parse_bool(Fragment::testing("123")).is_err());
	assert!(parse_bool(Fragment::testing("abc")).is_err());
	assert!(parse_bool(Fragment::testing("maybe")).is_err());
}

#[test]
fn test_case_insensitive_ambiguous() {
	assert!(parse_bool(Fragment::testing("Yes")).is_err());
	assert!(parse_bool(Fragment::testing("NO")).is_err());
	assert!(parse_bool(Fragment::testing("On")).is_err());
	assert!(parse_bool(Fragment::testing("OFF")).is_err());
}
