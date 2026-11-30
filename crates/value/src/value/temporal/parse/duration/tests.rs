// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::parse_duration;
use crate::fragment::Fragment;

#[test]
fn test_days() {
	let fragment = Fragment::testing("P1D");
	let duration = parse_duration(fragment).unwrap();

	assert_eq!(duration.get_days(), 1);
	assert_eq!(duration.get_nanos(), 0);
}

#[test]
fn test_time_hours_minutes() {
	let fragment = Fragment::testing("PT2H30M");
	let duration = parse_duration(fragment).unwrap();

	assert_eq!(duration.get_nanos(), (2 * 60 * 60 + 30 * 60) * 1_000_000_000);
}

#[test]
fn test_comptokenize() {
	let fragment = Fragment::testing("P1DT2H30M");
	let duration = parse_duration(fragment).unwrap();

	let expected_nanos = (2 * 60 * 60 + 30 * 60) * 1_000_000_000;
	assert_eq!(duration.get_days(), 1);
	assert_eq!(duration.get_nanos(), expected_nanos);
}

#[test]
fn test_seconds_only() {
	let fragment = Fragment::testing("PT45S");
	let duration = parse_duration(fragment).unwrap();
	assert_eq!(duration.get_nanos(), 45 * 1_000_000_000);
}

#[test]
fn test_minutes_only() {
	let fragment = Fragment::testing("PT5M");
	let duration = parse_duration(fragment).unwrap();
	assert_eq!(duration.get_nanos(), 5 * 60 * 1_000_000_000);
}

#[test]
fn test_hours_only() {
	let fragment = Fragment::testing("PT1H");
	let duration = parse_duration(fragment).unwrap();
	assert_eq!(duration.get_nanos(), 60 * 60 * 1_000_000_000);
}

#[test]
fn test_weeks() {
	let fragment = Fragment::testing("P1W");
	let duration = parse_duration(fragment).unwrap();
	assert_eq!(duration.get_days(), 7);
	assert_eq!(duration.get_nanos(), 0);
}

#[test]
fn test_years() {
	let fragment = Fragment::testing("P1Y");
	let duration = parse_duration(fragment).unwrap();
	assert_eq!(duration.get_months(), 12);
	assert_eq!(duration.get_days(), 0);
	assert_eq!(duration.get_nanos(), 0);
}

#[test]
fn test_months() {
	let fragment = Fragment::testing("P1M");
	let duration = parse_duration(fragment).unwrap();
	assert_eq!(duration.get_months(), 1);
	assert_eq!(duration.get_days(), 0);
	assert_eq!(duration.get_nanos(), 0);
}

#[test]
fn test_full_format() {
	let fragment = Fragment::testing("P1Y2M3DT4H5M6S");
	let duration = parse_duration(fragment).unwrap();
	let expected_months = 12 + 2;
	let expected_days = 3;
	let expected_nanos = 4 * 60 * 60 * 1_000_000_000 + 5 * 60 * 1_000_000_000 + 6 * 1_000_000_000;
	assert_eq!(duration.get_months(), expected_months);
	assert_eq!(duration.get_days(), expected_days);
	assert_eq!(duration.get_nanos(), expected_nanos);
}

#[test]
fn test_invalid_format() {
	let fragment = Fragment::testing("invalid");
	let err = parse_duration(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_004");
}

#[test]
fn test_invalid_character() {
	let fragment = Fragment::testing("P1X");
	let err = parse_duration(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_014");
}

#[test]
fn test_years_in_time_part() {
	let fragment = Fragment::testing("PTY");
	let err = parse_duration(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_016");
}

#[test]
fn test_weeks_in_time_part() {
	let fragment = Fragment::testing("PTW");
	let err = parse_duration(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_016");
}

#[test]
fn test_days_in_time_part() {
	let fragment = Fragment::testing("PTD");
	let err = parse_duration(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_016");
}

#[test]
fn test_hours_in_date_part() {
	let fragment = Fragment::testing("P1H");
	let err = parse_duration(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_016");
}

#[test]
fn test_seconds_in_date_part() {
	let fragment = Fragment::testing("P1S");
	let err = parse_duration(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_016");
}

#[test]
fn test_incomplete_specification() {
	let fragment = Fragment::testing("P1");
	let err = parse_duration(fragment).unwrap_err();
	assert_eq!(err.0.code, "TEMPORAL_015");
}

#[test]
fn test_human_seconds() {
	let d = parse_duration(Fragment::testing("30s")).unwrap();
	assert_eq!(d.get_nanos(), 30 * 1_000_000_000);
}

#[test]
fn test_human_minutes() {
	let d = parse_duration(Fragment::testing("5m")).unwrap();
	assert_eq!(d.get_nanos(), 5 * 60 * 1_000_000_000);
}

#[test]
fn test_human_hours() {
	let d = parse_duration(Fragment::testing("1h")).unwrap();
	assert_eq!(d.get_nanos(), 60 * 60 * 1_000_000_000);
}

#[test]
fn test_human_days() {
	let d = parse_duration(Fragment::testing("1d")).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.get_nanos(), 0);
}

#[test]
fn test_human_months() {
	let d = parse_duration(Fragment::testing("3mo")).unwrap();
	assert_eq!(d.get_months(), 3);
}

#[test]
fn test_human_years() {
	let d = parse_duration(Fragment::testing("2y")).unwrap();
	assert_eq!(d.get_months(), 24);
}

#[test]
fn test_human_hours_minutes() {
	let d = parse_duration(Fragment::testing("2h30m")).unwrap();
	assert_eq!(d.get_nanos(), (2 * 60 * 60 + 30 * 60) * 1_000_000_000);
}

#[test]
fn test_human_days_hours_minutes() {
	let d = parse_duration(Fragment::testing("1d2h30m")).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.get_nanos(), (2 * 60 * 60 + 30 * 60) * 1_000_000_000);
}

#[test]
fn test_human_full_format() {
	let d = parse_duration(Fragment::testing("1y2mo3d4h5m6s")).unwrap();
	assert_eq!(d.get_months(), 14);
	assert_eq!(d.get_days(), 3);
	let expected_nanos = (4 * 60 * 60 + 5 * 60 + 6) * 1_000_000_000;
	assert_eq!(d.get_nanos(), expected_nanos);
}

#[test]
fn test_human_milliseconds() {
	let d = parse_duration(Fragment::testing("500ms")).unwrap();
	assert_eq!(d.get_nanos(), 500 * 1_000_000);
}

#[test]
fn test_human_microseconds() {
	let d = parse_duration(Fragment::testing("100us")).unwrap();
	assert_eq!(d.get_nanos(), 100 * 1_000);
}

#[test]
fn test_human_nanoseconds() {
	let d = parse_duration(Fragment::testing("50ns")).unwrap();
	assert_eq!(d.get_nanos(), 50);
}

#[test]
fn test_human_seconds_with_milliseconds() {
	let d = parse_duration(Fragment::testing("1s500ms")).unwrap();
	assert_eq!(d.get_nanos(), 1_000_000_000 + 500 * 1_000_000);
}

#[test]
fn test_human_zero() {
	let d = parse_duration(Fragment::testing("0s")).unwrap();
	assert_eq!(d.get_months(), 0);
	assert_eq!(d.get_days(), 0);
	assert_eq!(d.get_nanos(), 0);
}

#[test]
fn test_human_all_sub_second() {
	let d = parse_duration(Fragment::testing("123ms456us789ns")).unwrap();
	assert_eq!(d.get_nanos(), 123 * 1_000_000 + 456 * 1_000 + 789);
}
