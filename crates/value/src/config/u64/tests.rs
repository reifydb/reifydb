// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::tests::{config, rejected};
use crate::value::Value;

#[test]
fn casts_every_unsigned_width() {
	let cfg = config(vec![
		("a", Value::Uint1(1)),
		("b", Value::Uint16(2)),
		("c", Value::Uint32(3)),
		("d", Value::Uint64(4)),
		("e", Value::Uint128(5)),
	]);
	assert_eq!(cfg.u64("a").unwrap(), Some(1));
	assert_eq!(cfg.u64("b").unwrap(), Some(2));
	assert_eq!(cfg.u64("c").unwrap(), Some(3));
	assert_eq!(cfg.u64("d").unwrap(), Some(4));
	assert_eq!(cfg.u64("e").unwrap(), Some(5), "Uint128 within range coerces to u64");
}

#[test]
fn casts_non_negative_signed_width() {
	let cfg = config(vec![
		("a", Value::Int1(1)),
		("b", Value::Int16(2)),
		("c", Value::Int32(3)),
		("d", Value::Int64(4)),
		("e", Value::Int128(5)),
	]);
	assert_eq!(cfg.u64("a").unwrap(), Some(1));
	assert_eq!(cfg.u64("b").unwrap(), Some(2));
	assert_eq!(cfg.u64("c").unwrap(), Some(3));
	assert_eq!(cfg.u64("d").unwrap(), Some(4));
	assert_eq!(cfg.u64("e").unwrap(), Some(5), "non-negative Int128 coerces to u64");
}

#[test]
fn rejects_negative_signed() {
	let cfg = config(vec![("a", Value::Int1(-1)), ("b", Value::Int32(-3)), ("c", Value::Int128(-7))]);
	assert_eq!(rejected(cfg.u64("a"), "a"), "CONV_007", "negative does not coerce to unsigned");
	assert_eq!(rejected(cfg.u64("b"), "b"), "CONV_007", "negative does not coerce to unsigned");
	assert_eq!(rejected(cfg.u64("c"), "c"), "CONV_007", "negative does not coerce to unsigned");
}

#[test]
fn rejects_uint128_above_u64_max() {
	let cfg = config(vec![("a", Value::Uint128(u64::MAX as u128 + 1))]);
	assert_eq!(rejected(cfg.u64("a"), "a"), "CONV_007", "Uint128 above u64::MAX is range-checked and rejected");
}

#[test]
fn rejects_non_integer_values() {
	let cfg = config(vec![("f", Value::float64(1.0)), ("s", Value::utf8("3")), ("b", Value::Bool(true))]);
	assert_eq!(rejected(cfg.u64("f"), "f"), "CONV_006", "floats do not coerce to u64");
	assert_eq!(rejected(cfg.u64("s"), "s"), "CONV_006", "strings are not integers");
	assert_eq!(rejected(cfg.u64("b"), "b"), "CONV_006", "booleans are not integers");
}

#[test]
fn opt_and_or_handle_absent() {
	let cfg = config(vec![("present", Value::Uint32(9))]);
	assert_eq!(cfg.u64("absent").unwrap(), None);
	assert_eq!(cfg.u64_or("present", 1).unwrap(), 9);
	assert_eq!(cfg.u64_or("absent", 1).unwrap(), 1);
}

#[test]
fn require_returns_value_when_present() {
	let cfg = config(vec![("window_duration", Value::Uint64(60))]);
	assert_eq!(cfg.require_u64("window_duration").unwrap(), 60);
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_u64("window_duration"), "window_duration"), "CONV_005");
}
