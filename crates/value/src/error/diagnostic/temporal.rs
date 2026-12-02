// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{Diagnostic, TemporalKind},
	fragment::Fragment,
};

fn temporal_unit_name(unit: char) -> &'static str {
	match unit {
		'Y' => "year",
		'M' => "month/minute",
		'W' => "week",
		'D' => "day",
		'H' => "hour",
		'S' => "second",
		_ => "unit",
	}
}

pub(crate) fn temporal(kind: TemporalKind, message: String, fragment: Fragment) -> Diagnostic {
	let (code, label, help, notes) = match &kind {
			TemporalKind::InvalidDateFormat => (
				"TEMPORAL_001",
				Some(format!("expected YYYY-MM-DD format, found '{}'", fragment.text())),
				Some("use the format YYYY-MM-DD (e.g., 2024-03-15)".to_string()),
				vec!["dates must have exactly 3 parts separated by hyphens".to_string()],
			),
			TemporalKind::InvalidDateTimeFormat => (
				"TEMPORAL_002",
				Some(format!("expected YYYY-MM-DDTHH:MM:SS format, found '{}'", fragment.text())),
				Some("use the format YYYY-MM-DDTHH:MM:SS[.fff][Z|±HH:MM] (e.g., 2024-03-15T14:30:45)".to_string()),
				vec!["datetime must contain 'T' separator between date and time parts".to_string()],
			),
			TemporalKind::InvalidTimeFormat => (
				"TEMPORAL_003",
				Some(format!("expected HH:MM:SS format, found '{}'", fragment.text())),
				Some("use the format HH:MM:SS[.fff][Z|±HH:MM] (e.g., 14:30:45)".to_string()),
				vec!["time must have exactly 3 parts separated by colons".to_string()],
			),
			TemporalKind::InvalidDurationFormat => (
				"TEMPORAL_004",
				Some(format!("expected P[n]Y[n]M[n]W[n]D[T[n]H[n]M[n]S] format, found '{}'", fragment.text())),
				Some("use ISO 8601 duration format starting with 'P' (e.g., P1D, PT2H30M, P1Y2M3DT4H5M6S)".to_string()),
				vec![
					"duration must start with 'P' followed by duration components".to_string(),
					"date part: P[n]Y[n]M[n]W[n]D (years, months, weeks, days)".to_string(),
					"time part: T[n]H[n]M[n]S (hours, minutes, seconds)".to_string(),
				],
			),
			TemporalKind::InvalidYear => (
				"TEMPORAL_005",
				Some(format!("year '{}' cannot be parsed as a number", fragment.text())),
				Some("ensure the year is a valid 4-digit number".to_string()),
				vec!["valid examples: 2024, 1999, 2000".to_string()],
			),
			TemporalKind::InvalidTimeComponentFormat { component } => (
				"TEMPORAL_029",
				Some(format!("{} '{}' must be exactly 2 digits", component, fragment.text())),
				Some(format!("ensure the {} is exactly 2 digits (e.g., 09, 14, 23)", component)),
				vec![format!("{} must be exactly 2 digits in HH:MM:SS format", component)],
			),
			TemporalKind::InvalidMonth => (
				"TEMPORAL_006",
				Some(format!("month '{}' cannot be parsed as a number (expected 1-12)", fragment.text())),
				Some("ensure the month is a valid number between 1 and 12".to_string()),
				vec!["valid examples: 01, 03, 12".to_string()],
			),
			TemporalKind::InvalidDay => (
				"TEMPORAL_007",
				Some(format!("day '{}' cannot be parsed as a number (expected 1-31)", fragment.text())),
				Some("ensure the day is a valid number between 1 and 31".to_string()),
				vec!["valid examples: 01, 15, 31".to_string()],
			),
			TemporalKind::InvalidHour => (
				"TEMPORAL_008",
				Some(format!("hour '{}' cannot be parsed as a number (expected 0-23)", fragment.text())),
				Some("ensure the hour is a valid number between 0 and 23 (use 24-hour format)".to_string()),
				vec![
					"valid examples: 09, 14, 23".to_string(),
					"hours must be in 24-hour format (00-23)".to_string(),
				],
			),
			TemporalKind::InvalidMinute => (
				"TEMPORAL_009",
				Some(format!("minute '{}' cannot be parsed as a number (expected 0-59)", fragment.text())),
				Some("ensure the minute is a valid number between 0 and 59".to_string()),
				vec!["valid examples: 00, 30, 59".to_string()],
			),
			TemporalKind::InvalidSecond => (
				"TEMPORAL_010",
				Some(format!("second '{}' cannot be parsed as a number (expected 0-59)", fragment.text())),
				Some("ensure the second is a valid number between 0 and 59".to_string()),
				vec!["valid examples: 00, 30, 59".to_string()],
			),
			TemporalKind::InvalidFractionalSeconds => (
				"TEMPORAL_011",
				Some(format!("fractional seconds '{}' cannot be parsed as a number", fragment.text())),
				Some("ensure fractional seconds contain only digits".to_string()),
				vec!["valid examples: 123, 999999, 000001".to_string()],
			),
			TemporalKind::InvalidDateValues => (
				"TEMPORAL_012",
				Some(format!("date '{}' represents an invalid calendar date", fragment.text())),
				Some("ensure the date exists in the calendar (e.g., no February 30)".to_string()),
				vec![
					"check month has correct number of days".to_string(),
					"consider leap years for February 29".to_string(),
				],
			),
			TemporalKind::InvalidTimeValues => (
				"TEMPORAL_013",
				Some(format!("time '{}' contains out-of-range values", fragment.text())),
				Some("ensure hours are 0-23, minutes and seconds are 0-59".to_string()),
				vec!["use 24-hour format for hours".to_string()],
			),
			TemporalKind::InvalidDurationCharacter => (
				"TEMPORAL_014",
				Some(format!("character '{}' is not valid in ISO 8601 duration", fragment.text())),
				Some("use only valid duration units: Y, M, W, D, H, m, S".to_string()),
				vec![
					"date part units: Y (years), M (months), W (weeks), D (days)".to_string(),
					"time part units: H (hours), m (minutes), S (seconds)".to_string(),
				],
			),
			TemporalKind::IncompleteDurationSpecification => (
				"TEMPORAL_015",
				Some(format!("number '{}' is missing a unit specifier", fragment.text())),
				Some("add a unit letter after the number (Y, M, W, D, H, M, or S)".to_string()),
				vec!["example: P1D (not P1), PT2H (not PT2)".to_string()],
			),
			TemporalKind::InvalidUnitInContext { unit, in_time_part } => {
				let context = if *in_time_part {
					"time part (after T)"
				} else {
					"date part (before T)"
				};
				let allowed = if *in_time_part { "H, M, S" } else { "Y, M, W, D" };
				(
					"TEMPORAL_016",
					Some(format!("unit '{}' is not allowed in the {}", unit, context)),
					Some(format!("use only {} in the {}", allowed, context)),
					vec![
						"date part (before T): Y, M, W, D".to_string(),
						"time part (after T): H, M, S".to_string(),
					],
				)
			}
			TemporalKind::InvalidDurationComponentValue { unit } => (
				"TEMPORAL_017",
				Some(format!("{} value '{}' cannot be parsed as a number", temporal_unit_name(*unit), fragment.text())),
				Some(format!("ensure the {} value is a valid number", temporal_unit_name(*unit))),
				vec![format!("valid examples: P1{}, P10{}", unit, unit)],
			),
			TemporalKind::UnrecognizedTemporalPattern => (
				"TEMPORAL_018",
				Some(format!("value '{}' does not match any temporal format", fragment.text())),
				Some("use one of the supported formats: date (YYYY-MM-DD), time (HH:MM:SS), datetime (YYYY-MM-DDTHH:MM:SS), or duration (P...)".to_string()),
				vec![
					"date: 2024-03-15".to_string(),
					"time: 14:30:45".to_string(),
					"datetime: 2024-03-15T14:30:45".to_string(),
					"duration: P1Y2M3DT4H5M6S".to_string(),
				],
			),
			TemporalKind::EmptyDateComponent => (
				"TEMPORAL_019",
				Some(format!("date component '{}' is empty", fragment.text())),
				Some("ensure all date parts (year, month, day) are provided".to_string()),
				vec!["date format: YYYY-MM-DD (e.g., 2024-03-15)".to_string()],
			),
			TemporalKind::EmptyTimeComponent => (
				"TEMPORAL_020",
				Some(format!("time component '{}' is empty", fragment.text())),
				Some("ensure all time parts (hour, minute, second) are provided".to_string()),
				vec!["time format: HH:MM:SS (e.g., 14:30:45)".to_string()],
			),
			TemporalKind::DuplicateDurationComponent { component } => (
				"TEMPORAL_021",
				Some(format!("duration component '{}' appears multiple times", component)),
				Some("each duration component (Y, M, W, D, H, M, S) can only appear once".to_string()),
				vec!["valid: P1Y2M3D".to_string(), "invalid: P1Y2Y (duplicate Y)".to_string()],
			),
			TemporalKind::OutOfOrderDurationComponent { component } => (
				"TEMPORAL_022",
				Some(format!("duration component '{}' appears out of order", component)),
				Some("duration components must appear in order: Y, M, W, D (before T), then H, M, S (after T)".to_string()),
				vec![
					"date part order: Y (years), M (months), W (weeks), D (days)".to_string(),
					"time part order: H (hours), M (minutes), S (seconds)".to_string(),
					"valid: P1Y2M3D, PT1H2M3S".to_string(),
					"invalid: P1D1Y (D before Y), PT1S1H (S before H)".to_string(),
				],
			),
			TemporalKind::DateTimeOutOfRange => (
				"TEMPORAL_023",
				Some("datetime value is outside the representable range".to_string()),
				Some("use a datetime between 1677-09-21T00:12:43.145224192Z and 2262-04-11T23:47:16.854775807Z".to_string()),
				vec!["DateTime is stored as nanoseconds since Unix epoch (i64)".to_string()],
			),
			TemporalKind::DateTimeOverflow { message: msg } => (
				"TEMPORAL_026",
				Some(msg.clone()),
				Some("ensure datetime values are within representable range".to_string()),
				vec![
					"DateTime is stored as nanoseconds since Unix epoch (i64)".to_string(),
					"valid range: 1677-09-21T00:12:43.145224192Z to 2262-04-11T23:47:16.854775807Z".to_string(),
				],
			),
			TemporalKind::DurationOverflow { message: msg } => (
				"TEMPORAL_024",
				Some(msg.clone()),
				Some("ensure duration values are within representable range".to_string()),
				vec![
					"months and days are stored as i32 (max ±2,147,483,647)".to_string(),
					"sub-day time is stored as nanoseconds in i64".to_string(),
				],
			),
			TemporalKind::DurationMixedSign { days, nanos } => (
				"TEMPORAL_025",
				Some(format!("duration days and nanos have mixed signs: days={}, nanos={}", days, nanos)),
				Some("days and nanos must share the same sign".to_string()),
				vec![
					"days and nanos are commensurable (1 day = 86400s) so they must agree in sign".to_string(),
					"months may differ in sign from days/nanos (months have variable length)".to_string(),
				],
			),
			TemporalKind::TimeOverflow { message: msg } => (
				"TEMPORAL_027",
				Some(msg.clone()),
				Some("ensure time values are within representable range".to_string()),
				vec![
					"Time is stored as nanoseconds since midnight (u64)".to_string(),
					"valid range: 00:00:00.000000000 to 23:59:59.999999999".to_string(),
				],
			),
			TemporalKind::DateOverflow { message: msg } => (
				"TEMPORAL_028",
				Some(msg.clone()),
				Some("ensure date values are within representable range".to_string()),
				vec![
					"Date is stored as days since epoch (i32)".to_string(),
					"valid range: approximately ±1,000,000 years from 1970".to_string(),
				],
			),
		};

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		fragment,
		label,
		help,
		notes,
		column: None,
		cause: None,
		operator_chain: None,
	}
}
