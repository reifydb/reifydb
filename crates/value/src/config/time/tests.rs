// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::testutil::{config, rejected};
use crate::value::{Value, date::Date, time::Time};

#[test]
fn casts_time_values() {
	let t = Time::new(13, 30, 0, 0).unwrap();
	let cfg = config(vec![("t", Value::Time(t))]);
	assert_eq!(cfg.time("t").unwrap(), Some(t));
}

#[test]
fn rejects_other_temporal_and_numeric() {
	let cfg = config(vec![("d", Value::Date(Date::new(2024, 1, 1).unwrap())), ("n", Value::Uint8(48600))]);
	assert_eq!(rejected(cfg.time("d"), "d"), "CONV_006", "a date does not coerce to a time");
	assert_eq!(rejected(cfg.time("n"), "n"), "CONV_006", "an integer does not coerce to a time");
}

#[test]
fn or_and_require_behavior() {
	let t = Time::new(13, 30, 0, 0).unwrap();
	let default = Time::midnight();
	let cfg = config(vec![("present", Value::Time(t))]);
	assert_eq!(cfg.time_or("present", default).unwrap(), t);
	assert_eq!(cfg.time_or("absent", default).unwrap(), default);
	assert_eq!(cfg.require_time("present").unwrap(), t);
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_time("k"), "k"), "CONV_005");
}
