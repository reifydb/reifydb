// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::testutil::{config, rejected};
use crate::value::Value;

#[test]
fn casts_boolean_values() {
	let cfg = config(vec![("t", Value::Boolean(true)), ("f", Value::Boolean(false))]);
	assert_eq!(cfg.bool("t").unwrap(), Some(true));
	assert_eq!(cfg.bool("f").unwrap(), Some(false));
}

#[test]
fn rejects_non_boolean_values() {
	let cfg = config(vec![
		("n", Value::Uint4(1)),
		("z", Value::Uint4(0)),
		("f", Value::float8(1.0)),
		("s", Value::utf8("true")),
	]);
	assert_eq!(rejected(cfg.bool("n"), "n"), "CONV_006", "integers do not coerce to bool");
	assert_eq!(rejected(cfg.bool("z"), "z"), "CONV_006", "zero does not coerce to false");
	assert_eq!(rejected(cfg.bool("f"), "f"), "CONV_006", "floats do not coerce to bool");
	assert_eq!(rejected(cfg.bool("s"), "s"), "CONV_006", "the string \"true\" is not a boolean");
}

#[test]
fn or_and_require_behavior() {
	let cfg = config(vec![("present", Value::Boolean(true))]);
	assert!(cfg.bool_or("present", false).unwrap(), "present value wins over default");
	assert!(cfg.bool_or("absent", true).unwrap(), "default returned when absent");
	assert!(cfg.require_bool("present").unwrap());
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_bool("k"), "k"), "CONV_005");
}
