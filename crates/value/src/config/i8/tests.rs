// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::tests::{config, rejected};
use crate::value::Value;

#[test]
fn casts_widths_that_fit() {
	let cfg = config(vec![("a", Value::Int1(-128)), ("b", Value::Int64(127)), ("c", Value::Uint32(5))]);
	assert_eq!(cfg.i8("a").unwrap(), Some(-128));
	assert_eq!(cfg.i8("b").unwrap(), Some(127), "wider signed within i8 range coerces down");
	assert_eq!(cfg.i8("c").unwrap(), Some(5), "unsigned within range coerces to i8");
}

#[test]
fn rejects_out_of_range() {
	let cfg = config(vec![("hi", Value::Int16(128)), ("lo", Value::Int16(-129)), ("u", Value::Uint1(200))]);
	assert_eq!(rejected(cfg.i8("hi"), "hi"), "CONV_007", "128 exceeds i8::MAX");
	assert_eq!(rejected(cfg.i8("lo"), "lo"), "CONV_007", "-129 below i8::MIN");
	assert_eq!(rejected(cfg.i8("u"), "u"), "CONV_007", "200 exceeds i8::MAX");
}

#[test]
fn rejects_non_integer() {
	let cfg = config(vec![("f", Value::float64(1.0)), ("s", Value::utf8("1"))]);
	assert_eq!(rejected(cfg.i8("f"), "f"), "CONV_006");
	assert_eq!(rejected(cfg.i8("s"), "s"), "CONV_006");
}

#[test]
fn or_and_require_behavior() {
	let cfg = config(vec![("present", Value::Int1(-9))]);
	assert_eq!(cfg.i8_or("present", 1).unwrap(), -9);
	assert_eq!(cfg.i8_or("absent", 1).unwrap(), 1);
	assert_eq!(cfg.require_i8("present").unwrap(), -9);
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_i8("k"), "k"), "CONV_005");
}
