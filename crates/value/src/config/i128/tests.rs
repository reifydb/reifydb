// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::tests::{config, rejected};
use crate::value::Value;

#[test]
fn casts_every_width_that_fits() {
	let cfg = config(vec![
		("a", Value::Int128(-170141183460469231731687303715884105728)),
		("b", Value::Uint64(u64::MAX)),
		("c", Value::Int4(-3)),
	]);
	assert_eq!(cfg.i128("a").unwrap(), Some(i128::MIN), "Int128 round-trips through i128");
	assert_eq!(cfg.i128("b").unwrap(), Some(u64::MAX as i128), "u64::MAX fits in i128");
	assert_eq!(cfg.i128("c").unwrap(), Some(-3));
}

#[test]
fn rejects_uint128_above_i128_max() {
	let cfg = config(vec![("u", Value::Uint128(i128::MAX as u128 + 1))]);
	assert_eq!(rejected(cfg.i128("u"), "u"), "CONV_007", "Uint128 above i128::MAX is range-checked and rejected");
}

#[test]
fn rejects_non_integer() {
	let cfg = config(vec![("f", Value::float64(1.0)), ("b", Value::Boolean(true))]);
	assert_eq!(rejected(cfg.i128("f"), "f"), "CONV_006");
	assert_eq!(rejected(cfg.i128("b"), "b"), "CONV_006");
}

#[test]
fn or_and_require_behavior() {
	let cfg = config(vec![("present", Value::Int128(-9))]);
	assert_eq!(cfg.i128_or("present", 1).unwrap(), -9);
	assert_eq!(cfg.i128_or("absent", 1).unwrap(), 1);
	assert_eq!(cfg.require_i128("present").unwrap(), -9);
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_i128("k"), "k"), "CONV_005");
}
