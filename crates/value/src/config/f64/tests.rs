// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::tests::{config, rejected};
use crate::value::Value;

#[test]
fn casts_both_float_widths() {
	let cfg = config(vec![("f8", Value::float64(0.70)), ("f4", Value::float32(0.5f32))]);
	assert_eq!(cfg.f64("f8").unwrap(), Some(0.70));
	assert_eq!(cfg.f64("f4").unwrap(), Some(0.5), "Float32 widens to f64");
}

#[test]
fn casts_a_decimal() {
	let cfg = config(vec![("d", Value::Decimal("1.05".parse().unwrap()))]);
	assert_eq!(cfg.f64("d").unwrap(), Some(1.05));
	assert_eq!(cfg.f64_or("d", 1.5).unwrap(), 1.05, "a present decimal must win over the default");
}

#[test]
fn casts_every_unsigned_width() {
	let cfg = config(vec![
		("a", Value::Uint1(1)),
		("b", Value::Uint16(2)),
		("c", Value::Uint32(3)),
		("d", Value::Uint64(4)),
		("e", Value::Uint128(5)),
	]);
	assert_eq!(cfg.f64("a").unwrap(), Some(1.0));
	assert_eq!(cfg.f64("b").unwrap(), Some(2.0));
	assert_eq!(cfg.f64("c").unwrap(), Some(3.0));
	assert_eq!(cfg.f64("d").unwrap(), Some(4.0));
	assert_eq!(cfg.f64("e").unwrap(), Some(5.0), "Uint128 coerces to f64");
}

#[test]
fn casts_every_signed_width() {
	let cfg = config(vec![
		("a", Value::Int1(-1)),
		("b", Value::Int16(-2)),
		("c", Value::Int32(-3)),
		("d", Value::Int64(-4)),
		("e", Value::Int128(-5)),
	]);
	assert_eq!(cfg.f64("a").unwrap(), Some(-1.0));
	assert_eq!(cfg.f64("b").unwrap(), Some(-2.0));
	assert_eq!(cfg.f64("c").unwrap(), Some(-3.0));
	assert_eq!(cfg.f64("d").unwrap(), Some(-4.0));
	assert_eq!(cfg.f64("e").unwrap(), Some(-5.0), "Int128 coerces to f64");
}

#[test]
fn rejects_non_numeric_values() {
	let cfg = config(vec![("s", Value::utf8("1.5")), ("b", Value::Bool(true))]);
	assert_eq!(rejected(cfg.f64("s"), "s"), "CONV_006", "strings are not numbers");
	assert_eq!(rejected(cfg.f64("b"), "b"), "CONV_006", "booleans are not numbers");
}

#[test]
fn or_and_require_behavior() {
	let cfg = config(vec![("present", Value::float64(0.70))]);
	assert_eq!(cfg.f64_or("present", 1.0).unwrap(), 0.70);
	assert_eq!(cfg.f64_or("absent", 0.70).unwrap(), 0.70);
	assert_eq!(cfg.require_f64("present").unwrap(), 0.70);
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_f64("k"), "k"), "CONV_005");
}
