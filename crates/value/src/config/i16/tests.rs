// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::tests::{config, rejected};
use crate::value::Value;

#[test]
fn casts_widths_that_fit() {
	let cfg = config(vec![("a", Value::Int8(-100)), ("b", Value::Int32(32767)), ("c", Value::Uint16(300))]);
	assert_eq!(cfg.i16("a").unwrap(), Some(-100));
	assert_eq!(cfg.i16("b").unwrap(), Some(32767));
	assert_eq!(cfg.i16("c").unwrap(), Some(300), "unsigned within range coerces to i16");
}

#[test]
fn rejects_out_of_range() {
	let cfg = config(vec![("hi", Value::Int32(32768)), ("u", Value::Uint32(40000))]);
	assert_eq!(rejected(cfg.i16("hi"), "hi"), "CONV_007", "32768 exceeds i16::MAX");
	assert_eq!(rejected(cfg.i16("u"), "u"), "CONV_007", "40000 exceeds i16::MAX");
}

#[test]
fn rejects_non_integer() {
	let cfg = config(vec![("f", Value::float32(1.0f32)), ("b", Value::Bool(true))]);
	assert_eq!(rejected(cfg.i16("f"), "f"), "CONV_006");
	assert_eq!(rejected(cfg.i16("b"), "b"), "CONV_006");
}

#[test]
fn or_and_require_behavior() {
	let cfg = config(vec![("present", Value::Int16(-9))]);
	assert_eq!(cfg.i16_or("present", 1).unwrap(), -9);
	assert_eq!(cfg.i16_or("absent", 1).unwrap(), 1);
	assert_eq!(cfg.require_i16("present").unwrap(), -9);
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_i16("k"), "k"), "CONV_005");
}
