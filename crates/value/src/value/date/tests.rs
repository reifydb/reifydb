// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use postcard::{from_bytes, to_allocvec};
use serde_json::{from_str, to_string};

use super::*;
use crate::{
	error::{TemporalKind, TypeError},
	value::duration::Duration,
};

#[test]
fn test_date_display_standard_dates() {
	let date = Date::new(2024, 3, 15).unwrap();
	assert_eq!(format!("{}", date), "2024-03-15");

	let date = Date::new(2000, 1, 1).unwrap();
	assert_eq!(format!("{}", date), "2000-01-01");

	let date = Date::new(1999, 12, 31).unwrap();
	assert_eq!(format!("{}", date), "1999-12-31");
}

#[test]
fn test_date_display_edge_cases() {
	let date = Date::new(1970, 1, 1).unwrap();
	assert_eq!(format!("{}", date), "1970-01-01");

	let date = Date::new(2024, 2, 29).unwrap();
	assert_eq!(format!("{}", date), "2024-02-29");

	let date = Date::new(2024, 1, 9).unwrap();
	assert_eq!(format!("{}", date), "2024-01-09");

	let date = Date::new(2024, 9, 1).unwrap();
	assert_eq!(format!("{}", date), "2024-09-01");
}

#[test]
fn test_date_display_boundary_dates() {
	let date = Date::new(1, 1, 1).unwrap();
	assert_eq!(format!("{}", date), "0001-01-01");

	let date = Date::new(9999, 12, 31).unwrap();
	assert_eq!(format!("{}", date), "9999-12-31");

	let date = Date::new(1900, 1, 1).unwrap();
	assert_eq!(format!("{}", date), "1900-01-01");

	let date = Date::new(2000, 1, 1).unwrap();
	assert_eq!(format!("{}", date), "2000-01-01");

	let date = Date::new(2100, 1, 1).unwrap();
	assert_eq!(format!("{}", date), "2100-01-01");
}

#[test]
fn test_date_display_negative_years() {
	let date = Date::new(0, 1, 1).unwrap();
	assert_eq!(format!("{}", date), "0000-01-01");

	let date = Date::new(-1, 1, 1).unwrap();
	assert_eq!(format!("{}", date), "-0001-01-01");

	let date = Date::new(-100, 12, 31).unwrap();
	assert_eq!(format!("{}", date), "-0100-12-31");
}

#[test]
fn test_date_display_default() {
	let date = Date::default();
	assert_eq!(format!("{}", date), "1970-01-01");
}

#[test]
fn test_date_display_all_months() {
	let months = [
		(1, "01"),
		(2, "02"),
		(3, "03"),
		(4, "04"),
		(5, "05"),
		(6, "06"),
		(7, "07"),
		(8, "08"),
		(9, "09"),
		(10, "10"),
		(11, "11"),
		(12, "12"),
	];

	for (month, expected) in months {
		let date = Date::new(2024, month, 15).unwrap();
		assert_eq!(format!("{}", date), format!("2024-{}-15", expected));
	}
}

#[test]
fn test_date_display_days_in_month() {
	let test_cases = [
		(2024, 1, 1, "2024-01-01"),
		(2024, 1, 31, "2024-01-31"),
		(2024, 2, 1, "2024-02-01"),
		(2024, 2, 29, "2024-02-29"),
		(2024, 4, 1, "2024-04-01"),
		(2024, 4, 30, "2024-04-30"),
		(2024, 12, 1, "2024-12-01"),
		(2024, 12, 31, "2024-12-31"),
	];

	for (year, month, day, expected) in test_cases {
		let date = Date::new(year, month, day).unwrap();
		assert_eq!(format!("{}", date), expected);
	}
}

#[test]
fn test_date_roundtrip() {
	let test_dates = [(1900, 1, 1), (1970, 1, 1), (2000, 2, 29), (2024, 12, 31), (2100, 6, 15)];

	for (year, month, day) in test_dates {
		let date = Date::new(year, month, day).unwrap();
		let days = date.to_days_since_epoch();
		let recovered = Date::from_days_since_epoch(days).unwrap();

		assert_eq!(date.year(), recovered.year());
		assert_eq!(date.month(), recovered.month());
		assert_eq!(date.day(), recovered.day());
	}
}

#[test]
fn test_leap_year_detection() {
	assert!(Date::is_leap_year(2000));
	assert!(Date::is_leap_year(2024));
	assert!(!Date::is_leap_year(1900));
	assert!(!Date::is_leap_year(2023));
}

#[test]
fn test_invalid_dates() {
	assert!(Date::new(2024, 0, 1).is_none());
	assert!(Date::new(2024, 13, 1).is_none());
	assert!(Date::new(2024, 1, 0).is_none());
	assert!(Date::new(2024, 1, 32).is_none());
	assert!(Date::new(2023, 2, 29).is_none());
	assert!(Date::new(2024, 4, 31).is_none());
}

#[test]
fn test_serde_roundtrip() {
	let date = Date::new(2024, 3, 15).unwrap();
	let json = to_string(&date).unwrap();

	assert_eq!(json, date.to_days_since_epoch().to_string());

	let recovered: Date = from_str(&json).unwrap();
	assert_eq!(date, recovered);
}

#[test]
fn test_serde_postcard_roundtrip_negative_years() {
	for (y, m, d) in [(-100, 12, 31), (0, 1, 1), (1970, 1, 1), (2024, 3, 15), (9999, 12, 31)] {
		let date = Date::new(y, m, d).unwrap();
		let bytes = to_allocvec(&date).unwrap();
		let recovered: Date = from_bytes(&bytes).unwrap();
		assert_eq!(date, recovered);
		assert_eq!(recovered.year(), y);
		assert_eq!(recovered.month(), m);
		assert_eq!(recovered.day(), d);
	}
}

#[test]
fn test_deserialize_rejects_out_of_range_days() {
	let json = 400_000_000i64.to_string();
	assert!(from_str::<Date>(&json).is_err());
}

fn assert_date_overflow<T: Debug>(result: Result<T, Box<TypeError>>) {
	let err = result.expect_err("expected DateOverflow error");
	match *err {
		TypeError::Temporal {
			kind: TemporalKind::DateOverflow {
				..
			},
			..
		} => {}
		other => panic!("expected DateOverflow, got: {:?}", other),
	}
}

#[test]
fn test_from_ymd_invalid_month() {
	assert_date_overflow(Date::from_ymd(2024, 0, 1));
	assert_date_overflow(Date::from_ymd(2024, 13, 1));
}

#[test]
fn test_from_ymd_invalid_day() {
	assert_date_overflow(Date::from_ymd(2024, 1, 0));
	assert_date_overflow(Date::from_ymd(2024, 1, 32));
}

#[test]
fn test_from_ymd_non_leap_year() {
	assert_date_overflow(Date::from_ymd(2023, 2, 29));
}

#[test]
fn saturating_add_sub_whole_days() {
	let base = Date::from_ymd(2024, 1, 15).unwrap();

	let forward = base.saturating_add(Duration::from_days(2).unwrap());
	assert_eq!(forward, Date::from_ymd(2024, 1, 17).unwrap());

	let backward = base.saturating_sub(Duration::from_days(2).unwrap());
	assert_eq!(backward, Date::from_ymd(2024, 1, 13).unwrap());
}

#[test]
fn saturating_sub_day_truncates() {
	let base = Date::from_ymd(2024, 1, 15).unwrap();

	let half_day = base.saturating_add(Duration::from_seconds(12 * 3600).unwrap());
	assert_eq!(half_day, base, "12h is sub-day and must not change the date");

	let day_and_half = base.saturating_add(Duration::from_seconds(36 * 3600).unwrap());
	assert_eq!(day_and_half, Date::from_ymd(2024, 1, 16).unwrap(), "36h truncates to 1 whole day");
}

#[test]
fn saturating_add_clamps_at_max() {
	let max = Date::from_days_since_epoch(365_250_000).unwrap();
	let clamped = max.saturating_add(Duration::from_days(10).unwrap());
	assert_eq!(clamped.to_days_since_epoch(), 365_250_000);
}

#[test]
fn saturating_sub_clamps_at_min() {
	let min = Date::from_days_since_epoch(-365_250_000).unwrap();
	let clamped = min.saturating_sub(Duration::from_days(10).unwrap());
	assert_eq!(clamped.to_days_since_epoch(), -365_250_000);
}
