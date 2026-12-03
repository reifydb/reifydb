// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::error::TemporalKind;

mod arrow_layout {
	use std::mem::offset_of;

	use arrow_buffer::IntervalMonthDayNano;

	use super::*;

	#[test]
	fn fields_sit_at_the_interval_month_day_nano_offsets() {
		assert_eq!(offset_of!(Duration, months), offset_of!(IntervalMonthDayNano, months));
		assert_eq!(offset_of!(Duration, days), offset_of!(IntervalMonthDayNano, days));
		assert_eq!(offset_of!(Duration, nanos), offset_of!(IntervalMonthDayNano, nanoseconds));
		assert_eq!(size_of::<Duration>(), size_of::<IntervalMonthDayNano>());
		assert_eq!(align_of::<Duration>(), align_of::<IntervalMonthDayNano>());
	}
}

mod max {
	use super::*;

	#[test]
	fn adding_max_to_a_duration_saturates_instead_of_panicking() {
		let saturated = Duration::from_hours_const(1).saturating_add(Duration::MAX);
		assert_eq!(saturated.months, i32::MAX);
		assert_eq!(saturated.days, i32::MAX);
	}

	#[test]
	fn maximum_outranks_every_ordinary_window() {
		assert_eq!(Duration::MAX, Duration::MAX);
		for window in [
			Duration::from_seconds_const(1),
			Duration::from_hours_const(24),
			Duration::from_seconds_const(365 * 86_400),
		] {
			assert!(window < Duration::MAX, "{window:?} must be shorter than forever");
		}
	}

	#[test]
	fn maximum_is_normalised() {
		const { assert!(Duration::MAX.nanos < NANOS_PER_DAY) };
		const { assert!(Duration::MAX.nanos >= 0) };
	}
}

mod ordering {
	use std::cmp::Ordering;

	use super::*;

	#[test]
	fn days_shorter_than_a_month_sort_below_it() {
		let month = Duration::from_months(1).unwrap();
		let twenty_nine_days = Duration::from_days(29).unwrap();

		assert_eq!(
			twenty_nine_days.cmp(&month),
			Ordering::Less,
			"twenty-nine days is shorter than a thirty day month and must sort below it"
		);
	}

	#[test]
	fn a_bound_expressed_in_seconds_rejects_shorter_spans_in_any_unit() {
		let one_second = Duration::from_seconds(1).unwrap();

		assert!(Duration::from_milliseconds(500).unwrap() < one_second, "500ms is below a one second bound");
		assert!(Duration::from_days(1).unwrap() > one_second, "a day is above a one second bound");
		assert!(Duration::from_months(1).unwrap() > one_second, "a month is above a one second bound");
	}
}

fn assert_overflow(result: Result<Duration, Box<TypeError>>) {
	let err = result.expect_err("expected DurationOverflow error");
	match *err {
		TypeError::Temporal {
			kind: TemporalKind::DurationOverflow {
				..
			},
			..
		} => {}
		other => panic!("expected DurationOverflow, got: {:?}", other),
	}
}

fn assert_mixed_sign(result: Result<Duration, Box<TypeError>>, expected_days: i32, expected_nanos: i64) {
	let err = result.expect_err("expected DurationMixedSign error");
	match *err {
		TypeError::Temporal {
			kind: TemporalKind::DurationMixedSign {
				days,
				nanos,
			},
			..
		} => {
			assert_eq!(days, expected_days, "days mismatch");
			assert_eq!(nanos, expected_nanos, "nanos mismatch");
		}
		other => panic!("expected DurationMixedSign, got: {:?}", other),
	}
}

#[test]
fn test_duration_iso_string_zero() {
	assert_eq!(Duration::zero().to_iso_string(), "PT0S");
	assert_eq!(Duration::from_seconds(0).unwrap().to_iso_string(), "PT0S");
	assert_eq!(Duration::from_nanoseconds(0).unwrap().to_iso_string(), "PT0S");
	assert_eq!(Duration::default().to_iso_string(), "PT0S");
}

#[test]
fn test_duration_iso_string_seconds() {
	assert_eq!(Duration::from_seconds(1).unwrap().to_iso_string(), "PT1S");
	assert_eq!(Duration::from_seconds(30).unwrap().to_iso_string(), "PT30S");
	assert_eq!(Duration::from_seconds(59).unwrap().to_iso_string(), "PT59S");
}

#[test]
fn test_duration_iso_string_minutes() {
	assert_eq!(Duration::from_minutes(1).unwrap().to_iso_string(), "PT1M");
	assert_eq!(Duration::from_minutes(30).unwrap().to_iso_string(), "PT30M");
	assert_eq!(Duration::from_minutes(59).unwrap().to_iso_string(), "PT59M");
}

#[test]
fn test_duration_iso_string_hours() {
	assert_eq!(Duration::from_hours(1).unwrap().to_iso_string(), "PT1H");
	assert_eq!(Duration::from_hours(12).unwrap().to_iso_string(), "PT12H");
	assert_eq!(Duration::from_hours(23).unwrap().to_iso_string(), "PT23H");
}

#[test]
fn test_duration_iso_string_days() {
	assert_eq!(Duration::from_days(1).unwrap().to_iso_string(), "P1D");
	assert_eq!(Duration::from_days(7).unwrap().to_iso_string(), "P7D");
	assert_eq!(Duration::from_days(365).unwrap().to_iso_string(), "P365D");
}

#[test]
fn test_duration_iso_string_weeks() {
	assert_eq!(Duration::from_weeks(1).unwrap().to_iso_string(), "P7D");
	assert_eq!(Duration::from_weeks(2).unwrap().to_iso_string(), "P14D");
	assert_eq!(Duration::from_weeks(52).unwrap().to_iso_string(), "P364D");
}

#[test]
fn test_duration_iso_string_combined_time() {
	let d = Duration::new(0, 0, (60 * 60 + 30 * 60) * 1_000_000_000).unwrap();
	assert_eq!(d.to_iso_string(), "PT1H30M");

	let d = Duration::new(0, 0, (5 * 60 + 45) * 1_000_000_000).unwrap();
	assert_eq!(d.to_iso_string(), "PT5M45S");

	let d = Duration::new(0, 0, (2 * 60 * 60 + 30 * 60 + 45) * 1_000_000_000).unwrap();
	assert_eq!(d.to_iso_string(), "PT2H30M45S");
}

#[test]
fn test_duration_iso_string_combined_date_time() {
	assert_eq!(Duration::new(0, 1, 2 * 60 * 60 * 1_000_000_000).unwrap().to_iso_string(), "P1DT2H");
	assert_eq!(Duration::new(0, 1, 30 * 60 * 1_000_000_000).unwrap().to_iso_string(), "P1DT30M");
	assert_eq!(Duration::new(0, 1, (2 * 60 * 60 + 30 * 60) * 1_000_000_000).unwrap().to_iso_string(), "P1DT2H30M");
	assert_eq!(
		Duration::new(0, 1, (2 * 60 * 60 + 30 * 60 + 45) * 1_000_000_000).unwrap().to_iso_string(),
		"P1DT2H30M45S"
	);
}

#[test]
fn test_duration_iso_string_milliseconds() {
	assert_eq!(Duration::from_milliseconds(123).unwrap().to_iso_string(), "PT0.123S");
	assert_eq!(Duration::from_milliseconds(1).unwrap().to_iso_string(), "PT0.001S");
	assert_eq!(Duration::from_milliseconds(999).unwrap().to_iso_string(), "PT0.999S");
	assert_eq!(Duration::from_milliseconds(1500).unwrap().to_iso_string(), "PT1.5S");
}

#[test]
fn test_duration_iso_string_microseconds() {
	assert_eq!(Duration::from_microseconds(123456).unwrap().to_iso_string(), "PT0.123456S");
	assert_eq!(Duration::from_microseconds(1).unwrap().to_iso_string(), "PT0.000001S");
	assert_eq!(Duration::from_microseconds(999999).unwrap().to_iso_string(), "PT0.999999S");
	assert_eq!(Duration::from_microseconds(1500000).unwrap().to_iso_string(), "PT1.5S");
}

#[test]
fn test_duration_iso_string_nanoseconds() {
	assert_eq!(Duration::from_nanoseconds(123456789).unwrap().to_iso_string(), "PT0.123456789S");
	assert_eq!(Duration::from_nanoseconds(1).unwrap().to_iso_string(), "PT0.000000001S");
	assert_eq!(Duration::from_nanoseconds(999999999).unwrap().to_iso_string(), "PT0.999999999S");
	assert_eq!(Duration::from_nanoseconds(1500000000).unwrap().to_iso_string(), "PT1.5S");
}

#[test]
fn test_duration_iso_string_fractional_seconds() {
	let d = Duration::new(0, 0, 1_000_000_000 + 500 * 1_000_000).unwrap();
	assert_eq!(d.to_iso_string(), "PT1.5S");

	let d = Duration::new(0, 0, 2 * 1_000_000_000 + 123456 * 1_000).unwrap();
	assert_eq!(d.to_iso_string(), "PT2.123456S");

	let d = Duration::new(0, 0, 3 * 1_000_000_000 + 123456789).unwrap();
	assert_eq!(d.to_iso_string(), "PT3.123456789S");
}

#[test]
fn test_duration_iso_string_complex() {
	let d = Duration::new(0, 1, (2 * 60 * 60 + 30 * 60 + 45) * 1_000_000_000 + 123 * 1_000_000).unwrap();
	assert_eq!(d.to_iso_string(), "P1DT2H30M45.123S");

	let d = Duration::new(0, 7, (12 * 60 * 60 + 45 * 60 + 30) * 1_000_000_000 + 456789 * 1_000).unwrap();
	assert_eq!(d.to_iso_string(), "P7DT12H45M30.456789S");
}

#[test]
fn test_duration_iso_string_trailing_zeros() {
	assert_eq!(Duration::from_nanoseconds(100000000).unwrap().to_iso_string(), "PT0.1S");
	assert_eq!(Duration::from_nanoseconds(120000000).unwrap().to_iso_string(), "PT0.12S");
	assert_eq!(Duration::from_nanoseconds(123000000).unwrap().to_iso_string(), "PT0.123S");
	assert_eq!(Duration::from_nanoseconds(123400000).unwrap().to_iso_string(), "PT0.1234S");
	assert_eq!(Duration::from_nanoseconds(123450000).unwrap().to_iso_string(), "PT0.12345S");
	assert_eq!(Duration::from_nanoseconds(123456000).unwrap().to_iso_string(), "PT0.123456S");
	assert_eq!(Duration::from_nanoseconds(123456700).unwrap().to_iso_string(), "PT0.1234567S");
	assert_eq!(Duration::from_nanoseconds(123456780).unwrap().to_iso_string(), "PT0.12345678S");
	assert_eq!(Duration::from_nanoseconds(123456789).unwrap().to_iso_string(), "PT0.123456789S");
}

#[test]
fn test_duration_iso_string_negative() {
	assert_eq!(Duration::from_seconds(-30).unwrap().to_iso_string(), "PT-30S");
	assert_eq!(Duration::from_minutes(-5).unwrap().to_iso_string(), "PT-5M");
	assert_eq!(Duration::from_hours(-2).unwrap().to_iso_string(), "PT-2H");
	assert_eq!(Duration::from_days(-1).unwrap().to_iso_string(), "P-1D");
}

#[test]
fn test_duration_iso_string_large() {
	assert_eq!(Duration::from_days(1000).unwrap().to_iso_string(), "P1000D");
	assert_eq!(Duration::from_hours(25).unwrap().to_iso_string(), "P1DT1H");
	assert_eq!(Duration::from_minutes(1500).unwrap().to_iso_string(), "P1DT1H");
	assert_eq!(Duration::from_seconds(90000).unwrap().to_iso_string(), "P1DT1H");
}

#[test]
fn test_duration_iso_string_edge_cases() {
	assert_eq!(Duration::from_nanoseconds(1).unwrap().to_iso_string(), "PT0.000000001S");
	assert_eq!(Duration::from_nanoseconds(999999999).unwrap().to_iso_string(), "PT0.999999999S");
	assert_eq!(Duration::from_nanoseconds(1000000000).unwrap().to_iso_string(), "PT1S");
	assert_eq!(Duration::from_nanoseconds(60 * 1000000000).unwrap().to_iso_string(), "PT1M");
	assert_eq!(Duration::from_nanoseconds(3600 * 1000000000).unwrap().to_iso_string(), "PT1H");
	assert_eq!(Duration::from_nanoseconds(86400 * 1000000000).unwrap().to_iso_string(), "P1D");
}

#[test]
fn test_duration_iso_string_precision() {
	assert_eq!(Duration::from_nanoseconds(100).unwrap().to_iso_string(), "PT0.0000001S");
	assert_eq!(Duration::from_nanoseconds(10).unwrap().to_iso_string(), "PT0.00000001S");
	assert_eq!(Duration::from_nanoseconds(1).unwrap().to_iso_string(), "PT0.000000001S");
}

#[test]
fn test_duration_display_zero() {
	assert_eq!(format!("{}", Duration::zero()), "0s");
	assert_eq!(format!("{}", Duration::from_seconds(0).unwrap()), "0s");
	assert_eq!(format!("{}", Duration::from_nanoseconds(0).unwrap()), "0s");
	assert_eq!(format!("{}", Duration::default()), "0s");
}

#[test]
fn test_duration_display_seconds_only() {
	assert_eq!(format!("{}", Duration::from_seconds(1).unwrap()), "1s");
	assert_eq!(format!("{}", Duration::from_seconds(30).unwrap()), "30s");
	assert_eq!(format!("{}", Duration::from_seconds(59).unwrap()), "59s");
}

#[test]
fn test_duration_display_minutes_only() {
	assert_eq!(format!("{}", Duration::from_minutes(1).unwrap()), "1m");
	assert_eq!(format!("{}", Duration::from_minutes(30).unwrap()), "30m");
	assert_eq!(format!("{}", Duration::from_minutes(59).unwrap()), "59m");
}

#[test]
fn test_duration_display_hours_only() {
	assert_eq!(format!("{}", Duration::from_hours(1).unwrap()), "1h");
	assert_eq!(format!("{}", Duration::from_hours(12).unwrap()), "12h");
	assert_eq!(format!("{}", Duration::from_hours(23).unwrap()), "23h");
}

#[test]
fn test_duration_display_days_only() {
	assert_eq!(format!("{}", Duration::from_days(1).unwrap()), "1d");
	assert_eq!(format!("{}", Duration::from_days(7).unwrap()), "7d");
	assert_eq!(format!("{}", Duration::from_days(365).unwrap()), "365d");
}

#[test]
fn test_duration_display_weeks_only() {
	assert_eq!(format!("{}", Duration::from_weeks(1).unwrap()), "7d");
	assert_eq!(format!("{}", Duration::from_weeks(2).unwrap()), "14d");
	assert_eq!(format!("{}", Duration::from_weeks(52).unwrap()), "364d");
}

#[test]
fn test_duration_display_months_only() {
	assert_eq!(format!("{}", Duration::from_months(1).unwrap()), "1mo");
	assert_eq!(format!("{}", Duration::from_months(6).unwrap()), "6mo");
	assert_eq!(format!("{}", Duration::from_months(11).unwrap()), "11mo");
}

#[test]
fn test_duration_display_years_only() {
	assert_eq!(format!("{}", Duration::from_years(1).unwrap()), "1y");
	assert_eq!(format!("{}", Duration::from_years(10).unwrap()), "10y");
	assert_eq!(format!("{}", Duration::from_years(100).unwrap()), "100y");
}

#[test]
fn test_duration_display_combined_time() {
	let d = Duration::new(0, 0, (60 * 60 + 30 * 60) * 1_000_000_000).unwrap();
	assert_eq!(format!("{}", d), "1h30m");

	let d = Duration::new(0, 0, (5 * 60 + 45) * 1_000_000_000).unwrap();
	assert_eq!(format!("{}", d), "5m45s");

	let d = Duration::new(0, 0, (2 * 60 * 60 + 30 * 60 + 45) * 1_000_000_000).unwrap();
	assert_eq!(format!("{}", d), "2h30m45s");
}

#[test]
fn test_duration_display_combined_date_time() {
	assert_eq!(format!("{}", Duration::new(0, 1, 2 * 60 * 60 * 1_000_000_000).unwrap()), "1d2h");
	assert_eq!(format!("{}", Duration::new(0, 1, 30 * 60 * 1_000_000_000).unwrap()), "1d30m");
	assert_eq!(format!("{}", Duration::new(0, 1, (2 * 60 * 60 + 30 * 60) * 1_000_000_000).unwrap()), "1d2h30m");
	assert_eq!(
		format!("{}", Duration::new(0, 1, (2 * 60 * 60 + 30 * 60 + 45) * 1_000_000_000).unwrap()),
		"1d2h30m45s"
	);
}

#[test]
fn test_duration_display_years_months() {
	assert_eq!(format!("{}", Duration::new(13, 0, 0).unwrap()), "1y1mo");
	assert_eq!(format!("{}", Duration::new(27, 0, 0).unwrap()), "2y3mo");
}

#[test]
fn test_duration_display_full_components() {
	let nanos = (4 * 60 * 60 + 5 * 60 + 6) * 1_000_000_000i64;
	assert_eq!(format!("{}", Duration::new(14, 3, nanos).unwrap()), "1y2mo3d4h5m6s");
}

#[test]
fn test_duration_display_milliseconds() {
	assert_eq!(format!("{}", Duration::from_milliseconds(123).unwrap()), "123ms");
	assert_eq!(format!("{}", Duration::from_milliseconds(1).unwrap()), "1ms");
	assert_eq!(format!("{}", Duration::from_milliseconds(999).unwrap()), "999ms");
	assert_eq!(format!("{}", Duration::from_milliseconds(1500).unwrap()), "1s500ms");
}

#[test]
fn test_duration_display_microseconds() {
	assert_eq!(format!("{}", Duration::from_microseconds(123456).unwrap()), "123ms456us");
	assert_eq!(format!("{}", Duration::from_microseconds(1).unwrap()), "1us");
	assert_eq!(format!("{}", Duration::from_microseconds(999999).unwrap()), "999ms999us");
	assert_eq!(format!("{}", Duration::from_microseconds(1500000).unwrap()), "1s500ms");
}

#[test]
fn test_duration_display_nanoseconds() {
	assert_eq!(format!("{}", Duration::from_nanoseconds(123456789).unwrap()), "123ms456us789ns");
	assert_eq!(format!("{}", Duration::from_nanoseconds(1).unwrap()), "1ns");
	assert_eq!(format!("{}", Duration::from_nanoseconds(999999999).unwrap()), "999ms999us999ns");
	assert_eq!(format!("{}", Duration::from_nanoseconds(1500000000).unwrap()), "1s500ms");
}

#[test]
fn test_duration_display_sub_second_decomposition() {
	let d = Duration::new(0, 0, 1_000_000_000 + 500 * 1_000_000).unwrap();
	assert_eq!(format!("{}", d), "1s500ms");

	let d = Duration::new(0, 0, 2 * 1_000_000_000 + 123456 * 1_000).unwrap();
	assert_eq!(format!("{}", d), "2s123ms456us");

	let d = Duration::new(0, 0, 3 * 1_000_000_000 + 123456789).unwrap();
	assert_eq!(format!("{}", d), "3s123ms456us789ns");
}

#[test]
fn test_duration_display_complex() {
	let d = Duration::new(0, 1, (2 * 60 * 60 + 30 * 60 + 45) * 1_000_000_000 + 123 * 1_000_000).unwrap();
	assert_eq!(format!("{}", d), "1d2h30m45s123ms");

	let d = Duration::new(0, 7, (12 * 60 * 60 + 45 * 60 + 30) * 1_000_000_000 + 456789 * 1_000).unwrap();
	assert_eq!(format!("{}", d), "7d12h45m30s456ms789us");
}

#[test]
fn test_duration_display_sub_second_only() {
	assert_eq!(format!("{}", Duration::from_nanoseconds(100000000).unwrap()), "100ms");
	assert_eq!(format!("{}", Duration::from_nanoseconds(120000000).unwrap()), "120ms");
	assert_eq!(format!("{}", Duration::from_nanoseconds(123000000).unwrap()), "123ms");
	assert_eq!(format!("{}", Duration::from_nanoseconds(100).unwrap()), "100ns");
	assert_eq!(format!("{}", Duration::from_nanoseconds(10).unwrap()), "10ns");
	assert_eq!(format!("{}", Duration::from_nanoseconds(1000).unwrap()), "1us");
}

#[test]
fn test_duration_display_negative() {
	assert_eq!(format!("{}", Duration::from_seconds(-30).unwrap()), "-30s");
	assert_eq!(format!("{}", Duration::from_minutes(-5).unwrap()), "-5m");
	assert_eq!(format!("{}", Duration::from_hours(-2).unwrap()), "-2h");
	assert_eq!(format!("{}", Duration::from_days(-1).unwrap()), "-1d");
}

#[test]
fn test_duration_display_negative_sub_second() {
	assert_eq!(format!("{}", Duration::from_milliseconds(-500).unwrap()), "-500ms");
	assert_eq!(format!("{}", Duration::from_microseconds(-100).unwrap()), "-100us");
	assert_eq!(format!("{}", Duration::from_nanoseconds(-50).unwrap()), "-50ns");
}

#[test]
fn test_duration_display_large() {
	assert_eq!(format!("{}", Duration::from_days(1000).unwrap()), "1000d");
	assert_eq!(format!("{}", Duration::from_hours(25).unwrap()), "1d1h");
	assert_eq!(format!("{}", Duration::from_minutes(1500).unwrap()), "1d1h");
	assert_eq!(format!("{}", Duration::from_seconds(90000).unwrap()), "1d1h");
}

#[test]
fn test_duration_display_edge_cases() {
	assert_eq!(format!("{}", Duration::from_nanoseconds(1).unwrap()), "1ns");
	assert_eq!(format!("{}", Duration::from_nanoseconds(999999999).unwrap()), "999ms999us999ns");
	assert_eq!(format!("{}", Duration::from_nanoseconds(1000000000).unwrap()), "1s");
	assert_eq!(format!("{}", Duration::from_nanoseconds(60 * 1000000000).unwrap()), "1m");
	assert_eq!(format!("{}", Duration::from_nanoseconds(3600 * 1000000000).unwrap()), "1h");
	assert_eq!(format!("{}", Duration::from_nanoseconds(86400 * 1000000000).unwrap()), "1d");
}

#[test]
fn test_duration_display_abs_and_negate() {
	let d = Duration::from_seconds(-30).unwrap();
	assert_eq!(format!("{}", d.abs().unwrap()), "30s");

	let d = Duration::from_seconds(30).unwrap();
	assert_eq!(format!("{}", d.negate().unwrap()), "-30s");
}

#[test]
fn test_nanos_normalize_to_days() {
	let d = Duration::new(0, 0, 86_400_000_000_000).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.get_nanos(), 0);
}

#[test]
fn test_nanos_normalize_to_days_with_remainder() {
	let d = Duration::new(0, 0, 86_400_000_000_000 + 1_000_000_000).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.get_nanos(), 1_000_000_000);
}

#[test]
fn test_nanos_normalize_negative() {
	let d = Duration::new(0, 0, -86_400_000_000_000).unwrap();
	assert_eq!(d.get_days(), -1);
	assert_eq!(d.get_nanos(), 0);
}

#[test]
fn test_normalized_equality() {
	let d1 = Duration::new(0, 0, 86_400_000_000_000).unwrap();
	let d2 = Duration::new(0, 1, 0).unwrap();
	assert_eq!(d1, d2);
}

#[test]
fn test_normalized_ordering() {
	let d1 = Duration::new(0, 0, 86_400_000_000_000 + 1).unwrap();
	let d2 = Duration::new(0, 1, 0).unwrap();
	assert!(d1 > d2);
}

#[test]
fn test_mixed_sign_months_days_allowed() {
	let d = Duration::new(1, -15, 0).unwrap();
	assert_eq!(d.get_months(), 1);
	assert_eq!(d.get_days(), -15);
}

#[test]
fn test_mixed_sign_months_nanos_allowed() {
	let d = Duration::new(-1, 0, 1_000_000_000).unwrap();
	assert_eq!(d.get_months(), -1);
	assert_eq!(d.get_nanos(), 1_000_000_000);
}

#[test]
fn test_mixed_sign_days_positive_nanos_negative() {
	assert_mixed_sign(Duration::new(0, 1, -1), 1, -1);
}

#[test]
fn test_mixed_sign_days_negative_nanos_positive() {
	assert_mixed_sign(Duration::new(0, -1, 1), -1, 1);
}

#[test]
fn test_is_positive_negative_mutually_exclusive() {
	let durations = [
		Duration::new(1, 0, 0).unwrap(),
		Duration::new(0, 1, 0).unwrap(),
		Duration::new(0, 0, 1).unwrap(),
		Duration::new(-1, 0, 0).unwrap(),
		Duration::new(0, -1, 0).unwrap(),
		Duration::new(0, 0, -1).unwrap(),
		Duration::new(1, 1, 1).unwrap(),
		Duration::new(-1, -1, -1).unwrap(),
		Duration::new(1, -15, 0).unwrap(),
		Duration::new(-1, 15, 0).unwrap(),
		Duration::zero(),
	];
	for d in durations {
		assert!(!(d.is_positive() && d.is_negative()), "Duration {:?} is both positive and negative", d);
	}
}

#[test]
fn test_mixed_months_days_is_neither_positive_nor_negative() {
	let d = Duration::new(1, -15, 0).unwrap();
	assert!(!d.is_positive());
	assert!(!d.is_negative());
}

#[test]
fn test_from_days_overflow() {
	assert_overflow(Duration::from_days(i32::MAX as i64 + 1));
}

#[test]
fn test_months_positive_days_negative_ok() {
	let d = Duration::new(1, -15, 0).unwrap();
	assert_eq!(d.get_months(), 1);
	assert_eq!(d.get_days(), -15);
	assert_eq!(d.get_nanos(), 0);
}

#[test]
fn test_months_negative_days_positive_ok() {
	let d = Duration::new(-1, 15, 0).unwrap();
	assert_eq!(d.get_months(), -1);
	assert_eq!(d.get_days(), 15);
}

#[test]
fn test_months_positive_nanos_negative_ok() {
	let d = Duration::new(1, 0, -1_000_000_000).unwrap();
	assert_eq!(d.get_months(), 1);
	assert_eq!(d.get_nanos(), -1_000_000_000);
}

#[test]
fn test_months_negative_nanos_positive_ok() {
	let d = Duration::new(-1, 0, 1_000_000_000).unwrap();
	assert_eq!(d.get_months(), -1);
	assert_eq!(d.get_nanos(), 1_000_000_000);
}

#[test]
fn test_months_positive_days_negative_nanos_negative_ok() {
	let d = Duration::new(2, -3, -1_000_000_000).unwrap();
	assert_eq!(d.get_months(), 2);
	assert_eq!(d.get_days(), -3);
	assert_eq!(d.get_nanos(), -1_000_000_000);
}

#[test]
fn test_months_negative_days_positive_nanos_positive_ok() {
	let d = Duration::new(-2, 3, 1_000_000_000).unwrap();
	assert_eq!(d.get_months(), -2);
	assert_eq!(d.get_days(), 3);
	assert_eq!(d.get_nanos(), 1_000_000_000);
}

#[test]
fn test_days_positive_nanos_negative_with_months_err() {
	assert_mixed_sign(Duration::new(5, 1, -1), 1, -1);
}

#[test]
fn test_days_negative_nanos_positive_with_months_err() {
	assert_mixed_sign(Duration::new(-5, -1, 1), -1, 1);
}

#[test]
fn test_nanos_normalization_causes_days_nanos_mixed_sign_err() {
	assert_mixed_sign(Duration::new(0, -3, 2 * 86_400_000_000_000 + 1), -1, 1);
}

#[test]
fn test_positive_months_negative_days_is_neither() {
	let d = Duration::new(1, -15, 0).unwrap();
	assert!(!d.is_positive());
	assert!(!d.is_negative());
}

#[test]
fn test_negative_months_positive_days_is_neither() {
	let d = Duration::new(-1, 15, 0).unwrap();
	assert!(!d.is_positive());
	assert!(!d.is_negative());
}

#[test]
fn test_positive_months_negative_days_negative_nanos_is_neither() {
	let d = Duration::new(2, -3, -1_000_000_000).unwrap();
	assert!(!d.is_positive());
	assert!(!d.is_negative());
}

#[test]
fn test_all_positive_is_positive() {
	let d = Duration::new(1, 2, 3).unwrap();
	assert!(d.is_positive());
	assert!(!d.is_negative());
}

#[test]
fn test_all_negative_is_negative() {
	let d = Duration::new(-1, -2, -3).unwrap();
	assert!(!d.is_positive());
	assert!(d.is_negative());
}

#[test]
fn test_zero_is_neither_positive_nor_negative() {
	assert!(!Duration::zero().is_positive());
	assert!(!Duration::zero().is_negative());
}

#[test]
fn test_only_months_positive() {
	let d = Duration::new(1, 0, 0).unwrap();
	assert!(d.is_positive());
}

#[test]
fn test_only_days_negative() {
	let d = Duration::new(0, -1, 0).unwrap();
	assert!(d.is_negative());
}

#[test]
fn test_normalization_nanos_into_negative_days() {
	let d = Duration::new(-5, 0, -2 * 86_400_000_000_000).unwrap();
	assert_eq!(d.get_months(), -5);
	assert_eq!(d.get_days(), -2);
	assert_eq!(d.get_nanos(), 0);
}

#[test]
fn test_normalization_nanos_into_days_with_mixed_months() {
	let d = Duration::new(3, 1, 86_400_000_000_000 + 500_000_000).unwrap();
	assert_eq!(d.get_months(), 3);
	assert_eq!(d.get_days(), 2);
	assert_eq!(d.get_nanos(), 500_000_000);
}

#[test]
fn test_try_sub_month_minus_days() {
	let a = Duration::new(1, 0, 0).unwrap();
	let b = Duration::new(0, 15, 0).unwrap();
	let result = a.try_sub(b).unwrap();
	assert_eq!(result.get_months(), 1);
	assert_eq!(result.get_days(), -15);
}

#[test]
fn test_try_sub_day_minus_month() {
	let a = Duration::new(0, 1, 0).unwrap();
	let b = Duration::new(1, 0, 0).unwrap();
	let result = a.try_sub(b).unwrap();
	assert_eq!(result.get_months(), -1);
	assert_eq!(result.get_days(), 1);
}

#[test]
fn test_try_add_mixed_months_days() {
	let a = Duration::new(2, -10, 0).unwrap();
	let b = Duration::new(-1, -5, 0).unwrap();
	let result = a.try_add(b).unwrap();
	assert_eq!(result.get_months(), 1);
	assert_eq!(result.get_days(), -15);
}

#[test]
fn test_try_sub_days_nanos_mixed_sign_err() {
	let a = Duration::new(0, 1, 0).unwrap();
	let b = Duration::new(0, 0, 1).unwrap();
	assert_mixed_sign(a.try_sub(b), 1, -1);
}

#[test]
fn test_try_mul_preserves_mixed_months() {
	let d = Duration::new(1, -3, 0).unwrap();
	let result = d.try_mul(2).unwrap();
	assert_eq!(result.get_months(), 2);
	assert_eq!(result.get_days(), -6);
}

#[test]
fn test_from_days_underflow() {
	assert_overflow(Duration::from_days(i32::MIN as i64 - 1));
}

#[test]
fn test_from_months_overflow() {
	assert_overflow(Duration::from_months(i32::MAX as i64 + 1));
}

#[test]
fn test_from_years_overflow() {
	assert_overflow(Duration::from_years(i32::MAX as i64 / 12 + 1));
}

#[test]
fn test_from_weeks_overflow() {
	assert_overflow(Duration::from_weeks(i32::MAX as i64 / 7 + 1));
}

#[test]
fn test_mul_months_truncation() {
	let d = Duration::from_months(1).unwrap();
	assert_overflow(d.try_mul(i32::MAX as i64 + 1));
}

#[test]
fn test_mul_days_truncation() {
	let d = Duration::from_days(1).unwrap();
	assert_overflow(d.try_mul(i32::MAX as i64 + 1));
}

fn assert_total_overflow(result: Result<i64, Box<TypeError>>) {
	let err = result.expect_err("expected DurationOverflow error");
	match *err {
		TypeError::Temporal {
			kind: TemporalKind::DurationOverflow {
				..
			},
			..
		} => {}
		other => panic!("expected DurationOverflow, got: {:?}", other),
	}
}

#[test]
fn test_total_seconds_roundtrips_across_day_boundary() {
	let d = Duration::from_seconds(90_000).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.seconds().unwrap(), 90_000);
}

#[test]
fn test_total_milliseconds_roundtrips_across_day_boundary() {
	let d = Duration::from_milliseconds(90_000_000).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.milliseconds().unwrap(), 90_000_000);
}

#[test]
fn test_total_microseconds_roundtrips_across_day_boundary() {
	let d = Duration::from_microseconds(90_000_000_000).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.microseconds().unwrap(), 90_000_000_000);
}

#[test]
fn test_total_nanoseconds_roundtrips_across_day_boundary() {
	let d = Duration::from_nanoseconds(90_000_000_000_000).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.nanoseconds().unwrap(), 90_000_000_000_000);
	assert_eq!(d.as_nanos().unwrap(), 90_000_000_000_000);
}

#[test]
fn test_total_from_minutes_crossing_day() {
	let d = Duration::from_minutes(1_500).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.seconds().unwrap(), 90_000);
}

#[test]
fn test_total_from_hours_crossing_day() {
	let d = Duration::from_hours(25).unwrap();
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.seconds().unwrap(), 90_000);
}

#[test]
fn test_total_from_days_counts_days() {
	let d = Duration::from_days(3).unwrap();
	assert_eq!(d.seconds().unwrap(), 3 * 86_400);
	assert_eq!(d.nanoseconds().unwrap(), 3 * NANOS_PER_DAY);
}

#[test]
fn test_total_from_weeks_counts_days() {
	let d = Duration::from_weeks(2).unwrap();
	assert_eq!(d.get_days(), 14);
	assert_eq!(d.seconds().unwrap(), 14 * 86_400);
}

#[test]
fn test_total_from_months_uses_thirty_days() {
	let d = Duration::from_months(5).unwrap();
	assert_eq!(d.get_months(), 5);
	assert_eq!(d.seconds().unwrap(), 5 * 30 * 86_400);
}

#[test]
fn test_total_from_years_uses_three_six_five_quarter_days() {
	let one_year = Duration::from_years(1).unwrap();
	assert_eq!(one_year.get_months(), 12);
	assert_eq!(one_year.seconds().unwrap(), 31_557_600);

	let three_sixty_five_days = Duration::from_days(365).unwrap();
	assert_eq!(three_sixty_five_days.seconds().unwrap(), 31_536_000);
	assert_ne!(one_year.seconds().unwrap(), three_sixty_five_days.seconds().unwrap());

	assert_eq!(Duration::from_years(2).unwrap().seconds().unwrap(), 2 * 31_557_600);
}

#[test]
fn test_total_months_split_into_years_and_residual() {
	let d = Duration::from_months(13).unwrap();
	assert_eq!(d.seconds().unwrap(), 31_557_600 + 30 * 86_400);
}

#[test]
fn test_total_new_combined_mixed_sign() {
	let d = Duration::new(1, -5, 0).unwrap();
	assert_eq!(d.seconds().unwrap(), 30 * 86_400 - 5 * 86_400);
}

#[test]
fn test_total_from_micros_infallible_roundtrips() {
	let micros: u64 = 90_000_000_000;
	let d = Duration::from_micros_infallible(micros);
	assert_eq!(d.get_days(), 1);
	assert_eq!(d.microseconds().unwrap(), micros as i64);
}

#[test]
fn test_total_from_nanos_infallible_roundtrips() {
	let nanos: u64 = 7 * 86_400_000_000_000 + 1_500_000_000;
	let d = Duration::from_nanos_infallible(nanos);
	assert_eq!(d.get_days(), 7);
	assert_eq!(d.nanoseconds().unwrap(), nanos as i64);
}

#[test]
fn test_from_nanos_infallible_clamps_instead_of_wrapping() {
	let d = Duration::from_nanos_infallible(u64::MAX);
	assert!(d.get_days() > 0, "an unrepresentable span must clamp to a positive duration");
}

#[test]
fn test_total_zero_is_zero_in_every_unit() {
	let d = Duration::zero();
	assert_eq!(d.seconds().unwrap(), 0);
	assert_eq!(d.milliseconds().unwrap(), 0);
	assert_eq!(d.microseconds().unwrap(), 0);
	assert_eq!(d.nanoseconds().unwrap(), 0);
	assert_eq!(d.as_nanos().unwrap(), 0);
}

#[test]
fn test_total_overflow_fails_loud_per_unit() {
	let d = Duration::new(0, i32::MAX, 0).unwrap();
	assert_eq!(d.seconds().unwrap(), i32::MAX as i64 * 86_400);
	assert_total_overflow(d.nanoseconds());
	assert_total_overflow(d.as_nanos());
}

#[test]
fn saturating_add_matches_try_add_in_range() {
	let a = Duration::new(1, 2, 3_000_000_000).unwrap();
	let b = Duration::new(0, 1, 1_000_000_000).unwrap();
	assert_eq!(a.saturating_add(b), a.try_add(b).unwrap());
	assert_eq!(a.saturating_sub(b), a.try_sub(b).unwrap());
}

#[test]
fn saturating_add_clamps_months_overflow() {
	let d = Duration::new(i32::MAX, 0, 0).unwrap().saturating_add(Duration::new(1000, 0, 0).unwrap());
	assert_eq!(d.get_months(), i32::MAX);
}

#[test]
fn saturating_add_clamps_days_overflow() {
	let d = Duration::new(0, i32::MAX, 0).unwrap().saturating_add(Duration::new(0, 1000, 0).unwrap());
	assert_eq!(d.get_days(), i32::MAX);
}

#[test]
fn saturating_sub_carries_mixed_sign() {
	let d = Duration::new(0, 1, 0).unwrap().saturating_sub(Duration::new(0, 0, 1).unwrap());
	assert_eq!(d.get_days(), 0);
	assert_eq!(d.get_nanos(), 86_399_999_999_999);
}

#[test]
fn saturating_mul_scales_and_clamps() {
	assert_eq!(Duration::from_seconds(1).unwrap().saturating_mul(60), Duration::from_seconds(60).unwrap());
	assert_eq!(Duration::new(0, i32::MAX, 0).unwrap().saturating_mul(2).get_days(), i32::MAX);
}

use std::{str::FromStr, time::Duration as StdDuration};

use super::Duration;

#[test]
fn from_str_parses_human_units() {
	assert_eq!(Duration::from_str("10ms").unwrap().to_std(), StdDuration::from_millis(10));
	assert_eq!("5s".parse::<Duration>().unwrap().to_std(), StdDuration::from_secs(5));
	assert_eq!("2m".parse::<Duration>().unwrap().to_std(), StdDuration::from_secs(120));
}

#[test]
fn from_str_trims_whitespace() {
	assert_eq!("  400ms  ".parse::<Duration>().unwrap().to_std(), StdDuration::from_millis(400));
}

#[test]
fn from_str_rejects_bare_integer() {
	assert!("5000".parse::<Duration>().is_err());
}

#[test]
fn from_str_rejects_garbage() {
	assert!("soon".parse::<Duration>().is_err());
	assert!("".parse::<Duration>().is_err());
}

#[test]
fn to_std_and_from_std_round_trip() {
	let std = StdDuration::from_millis(1234);
	assert_eq!(Duration::from_std(std).to_std(), std);
}

#[test]
fn to_std_saturates_negative_to_zero() {
	let negative = Duration::from_seconds(-5).unwrap();
	assert_eq!(negative.to_std(), StdDuration::ZERO);
}

#[test]
fn dividing_a_span_counts_whole_steps_and_drops_the_remainder() {
	let second = Duration::from_seconds(1).unwrap();

	assert_eq!(second.div_duration(Duration::from_milliseconds(250).unwrap()).unwrap(), 4);
	assert_eq!(second.div_duration(Duration::from_milliseconds(300).unwrap()).unwrap(), 3);
	assert_eq!(second.div_duration(Duration::from_seconds(2).unwrap()).unwrap(), 0);
}

#[test]
fn dividing_by_a_zero_span_is_refused_rather_than_panicking() {
	let err = Duration::from_seconds(1).unwrap().div_duration(Duration::zero());

	assert!(err.is_err(), "a zero divisor must be an error, not a division by zero");
}

#[test]
fn division_reads_the_whole_duration_not_just_its_nanosecond_field() {
	let day = Duration::from_days(1).unwrap();
	let hour = Duration::from_hours(1).unwrap();

	assert_eq!(day.div_duration(hour).unwrap(), 24);
	assert_eq!(day.get_nanos(), 0, "precondition: the dividend carries no nanoseconds of its own");
}
