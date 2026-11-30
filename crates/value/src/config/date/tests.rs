// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::testutil::{config, rejected};
use crate::value::{Value, date::Date, datetime::DateTime};

#[test]
fn casts_date_values() {
	let date = Date::new(2024, 3, 14).unwrap();
	let cfg = config(vec![("d", Value::Date(date))]);
	assert_eq!(cfg.date("d").unwrap(), Some(date));
}

#[test]
fn rejects_other_temporal_and_numeric() {
	let cfg = config(vec![("dt", Value::DateTime(DateTime::from_nanos(0))), ("n", Value::Uint4(20240314))]);
	assert_eq!(rejected(cfg.date("dt"), "dt"), "CONV_006", "a datetime does not coerce to a date");
	assert_eq!(rejected(cfg.date("n"), "n"), "CONV_006", "an integer does not coerce to a date");
}

#[test]
fn or_and_require_behavior() {
	let date = Date::new(2024, 3, 14).unwrap();
	let default = Date::new(1970, 1, 1).unwrap();
	let cfg = config(vec![("present", Value::Date(date))]);
	assert_eq!(cfg.date_or("present", default).unwrap(), date);
	assert_eq!(cfg.date_or("absent", default).unwrap(), default);
	assert_eq!(cfg.require_date("present").unwrap(), date);
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_date("k"), "k"), "CONV_005");
}
