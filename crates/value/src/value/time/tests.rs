// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use postcard::{from_bytes, to_allocvec};
use serde_json::{from_str, to_string};

use super::{nanos_in_day::NanosInDay, *};
use crate::error::{TemporalKind, TypeError};

#[test]
fn test_time_display_standard_format() {
	let time = Time::new(14, 30, 45, 123456789).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.123456789");

	let time = Time::new(0, 0, 0, 0).unwrap();
	assert_eq!(format!("{}", time), "00:00:00.000000000");

	let time = Time::new(23, 59, 59, 999999999).unwrap();
	assert_eq!(format!("{}", time), "23:59:59.999999999");
}

#[test]
fn test_time_display_millisecond_precision() {
	let time = Time::new(14, 30, 45, 123000000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.123000000");

	let time = Time::new(14, 30, 45, 1000000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.001000000");

	let time = Time::new(14, 30, 45, 999000000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.999000000");
}

#[test]
fn test_time_display_microsecond_precision() {
	let time = Time::new(14, 30, 45, 123456000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.123456000");

	let time = Time::new(14, 30, 45, 1000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000001000");

	let time = Time::new(14, 30, 45, 999999000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.999999000");
}

#[test]
fn test_time_display_nanosecond_precision() {
	let time = Time::new(14, 30, 45, 123456789).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.123456789");

	let time = Time::new(14, 30, 45, 1).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000000001");

	let time = Time::new(14, 30, 45, 999999999).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.999999999");
}

#[test]
fn test_time_display_zero_fractional_seconds() {
	let time = Time::new(14, 30, 45, 0).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000000000");

	let time = Time::new(0, 0, 0, 0).unwrap();
	assert_eq!(format!("{}", time), "00:00:00.000000000");
}

#[test]
fn test_time_display_edge_times() {
	let time = Time::new(0, 0, 0, 0).unwrap();
	assert_eq!(format!("{}", time), "00:00:00.000000000");

	let time = Time::new(23, 59, 59, 999999999).unwrap();
	assert_eq!(format!("{}", time), "23:59:59.999999999");

	let time = Time::new(12, 0, 0, 0).unwrap();
	assert_eq!(format!("{}", time), "12:00:00.000000000");

	let time = Time::new(23, 59, 58, 999999999).unwrap();
	assert_eq!(format!("{}", time), "23:59:58.999999999");

	let time = Time::new(0, 0, 1, 0).unwrap();
	assert_eq!(format!("{}", time), "00:00:01.000000000");
}

#[test]
fn test_time_display_special_times() {
	let midnight = Time::midnight();
	assert_eq!(format!("{}", midnight), "00:00:00.000000000");

	let noon = Time::noon();
	assert_eq!(format!("{}", noon), "12:00:00.000000000");

	let default = Time::default();
	assert_eq!(format!("{}", default), "00:00:00.000000000");
}

#[test]
fn test_time_display_all_hours() {
	for hour in 0..24 {
		let time = Time::new(hour, 30, 45, 123456789).unwrap();
		let expected = format!("{:02}:30:45.123456789", hour);
		assert_eq!(format!("{}", time), expected);
	}
}

#[test]
fn test_time_display_all_minutes() {
	for minute in 0..60 {
		let time = Time::new(14, minute, 45, 123456789).unwrap();
		let expected = format!("14:{:02}:45.123456789", minute);
		assert_eq!(format!("{}", time), expected);
	}
}

#[test]
fn test_time_display_all_seconds() {
	for second in 0..60 {
		let time = Time::new(14, 30, second, 123456789).unwrap();
		let expected = format!("14:30:{:02}.123456789", second);
		assert_eq!(format!("{}", time), expected);
	}
}

#[test]
fn test_time_display_from_hms() {
	let time = Time::from_hms(14, 30, 45).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000000000");

	let time = Time::from_hms(0, 0, 0).unwrap();
	assert_eq!(format!("{}", time), "00:00:00.000000000");

	let time = Time::from_hms(23, 59, 59).unwrap();
	assert_eq!(format!("{}", time), "23:59:59.000000000");
}

#[test]
fn test_time_display_from_hms_nano() {
	let time = Time::from_hms_nano(14, 30, 45, 123456789).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.123456789");

	let time = Time::from_hms_nano(0, 0, 0, 0).unwrap();
	assert_eq!(format!("{}", time), "00:00:00.000000000");

	let time = Time::from_hms_nano(23, 59, 59, 999999999).unwrap();
	assert_eq!(format!("{}", time), "23:59:59.999999999");
}

#[test]
fn test_time_display_from_nanos_since_midnight() {
	let time = Time::from_nanos_since_midnight(0).unwrap();
	assert_eq!(format!("{}", time), "00:00:00.000000000");

	let time = Time::from_nanos_since_midnight(1_000_000_000).unwrap();
	assert_eq!(format!("{}", time), "00:00:01.000000000");

	let time = Time::from_nanos_since_midnight(60_000_000_000).unwrap();
	assert_eq!(format!("{}", time), "00:01:00.000000000");

	let time = Time::from_nanos_since_midnight(3_600_000_000_000).unwrap();
	assert_eq!(format!("{}", time), "01:00:00.000000000");

	let nanos = 14 * 3600 * 1_000_000_000 + 30 * 60 * 1_000_000_000 + 45 * 1_000_000_000 + 123456789;
	let time = Time::from_nanos_since_midnight(nanos).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.123456789");
}

#[test]
fn test_time_display_boundary_values() {
	let nanos = 24 * 3600 * 1_000_000_000 - 1;
	let time = Time::from_nanos_since_midnight(nanos).unwrap();
	assert_eq!(format!("{}", time), "23:59:59.999999999");

	let time = Time::from_nanos_since_midnight(1).unwrap();
	assert_eq!(format!("{}", time), "00:00:00.000000001");
}

#[test]
fn test_time_display_precision_patterns() {
	let time = Time::new(14, 30, 45, 100000000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.100000000");

	let time = Time::new(14, 30, 45, 10000000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.010000000");

	let time = Time::new(14, 30, 45, 1000000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.001000000");

	let time = Time::new(14, 30, 45, 100000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000100000");

	let time = Time::new(14, 30, 45, 10000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000010000");

	let time = Time::new(14, 30, 45, 1000).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000001000");

	let time = Time::new(14, 30, 45, 100).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000000100");

	let time = Time::new(14, 30, 45, 10).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000000010");

	let time = Time::new(14, 30, 45, 1).unwrap();
	assert_eq!(format!("{}", time), "14:30:45.000000001");
}

#[test]
fn test_invalid_times() {
	assert!(Time::new(24, 0, 0, 0).is_none());
	assert!(Time::new(0, 60, 0, 0).is_none());
	assert!(Time::new(0, 0, 60, 0).is_none());
	assert!(Time::new(0, 0, 0, 1_000_000_000).is_none());
}

#[test]
fn test_time_roundtrip() {
	let test_times = [(0, 0, 0, 0), (12, 30, 45, 123456789), (23, 59, 59, 999999999)];

	for (h, m, s, n) in test_times {
		let time = Time::new(h, m, s, n).unwrap();
		let nanos = time.to_nanos_since_midnight();
		let recovered = Time::from_nanos_since_midnight(nanos).unwrap();

		assert_eq!(time.hour(), recovered.hour());
		assert_eq!(time.minute(), recovered.minute());
		assert_eq!(time.second(), recovered.second());
		assert_eq!(time.nanosecond(), recovered.nanosecond());
	}
}

#[test]
fn test_serde_roundtrip() {
	let time = Time::new(14, 30, 45, 123456789).unwrap();
	let json = to_string(&time).unwrap();

	assert_eq!(json, time.to_nanos_since_midnight().to_string());

	let recovered: Time = from_str(&json).unwrap();
	assert_eq!(time, recovered);
}

#[test]
fn test_serde_postcard_roundtrip_preserves_all_fields() {
	for (h, m, s, n) in [(0u32, 0u32, 0u32, 0u32), (14, 30, 45, 123456789), (23, 59, 59, 999999999)] {
		let time = Time::new(h, m, s, n).unwrap();
		let bytes = to_allocvec(&time).unwrap();
		let recovered: Time = from_bytes(&bytes).unwrap();
		assert_eq!(time, recovered);
		assert_eq!(recovered.hour(), h);
		assert_eq!(recovered.minute(), m);
		assert_eq!(recovered.second(), s);
		assert_eq!(recovered.nanosecond(), n);
	}
}

#[test]
fn test_deserialize_rejects_out_of_range_nanos() {
	let json = (NanosInDay::MAX.nanos() + 1).to_string();
	assert!(from_str::<Time>(&json).is_err());
}

fn assert_time_overflow<T: Debug>(result: Result<T, Box<TypeError>>) {
	let err = result.expect_err("expected TimeOverflow error");
	match *err {
		TypeError::Temporal {
			kind: TemporalKind::TimeOverflow {
				..
			},
			..
		} => {}
		other => panic!("expected TimeOverflow, got: {:?}", other),
	}
}

#[test]
fn test_from_hms_invalid_hour() {
	assert_time_overflow(Time::from_hms(24, 0, 0));
}

#[test]
fn test_from_hms_invalid_minute() {
	assert_time_overflow(Time::from_hms(0, 60, 0));
}

#[test]
fn test_from_hms_invalid_second() {
	assert_time_overflow(Time::from_hms(0, 0, 60));
}

#[test]
fn test_from_hms_nano_invalid_nano() {
	assert_time_overflow(Time::from_hms_nano(0, 0, 0, 1_000_000_000));
}

#[test]
fn saturating_sub_before_midnight_clamps_to_midnight() {
	let midnight = Time::midnight();
	assert_eq!(midnight.saturating_sub(Duration::from_seconds(1).unwrap()), midnight);
}

#[test]
fn saturating_add_past_end_of_day_clamps_to_max() {
	let late = Time::from_hms(23, 59, 59).unwrap();
	let max = Time::from_nanos_since_midnight(86_399_999_999_999).unwrap();
	assert_eq!(late.saturating_add(Duration::from_seconds(3600).unwrap()), max);
}

#[test]
fn saturating_add_sub_within_day() {
	let t = Time::from_hms(10, 30, 0).unwrap();
	assert_eq!(t.saturating_add(Duration::from_seconds(60).unwrap()), Time::from_hms(10, 31, 0).unwrap());
	assert_eq!(t.saturating_sub(Duration::from_seconds(60).unwrap()), Time::from_hms(10, 29, 0).unwrap());
}
