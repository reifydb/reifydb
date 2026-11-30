// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde_json::{from_value, json, to_value};

use super::*;

fn datetime() -> DateTime {
	DateTime::from_epoch_secs(1_700_000_000).unwrap()
}

#[test]
fn serializes_each_wrapper_as_iso8601() {
	let date = IsoDate(Date::from_ymd(2024, 3, 15).unwrap());
	assert_eq!(to_value(date).unwrap(), json!("2024-03-15"));

	let time = IsoTime(Time::from_hms_nano(14, 30, 15, 123_456_789).unwrap());
	assert_eq!(to_value(time).unwrap(), json!("14:30:15.123456789"));

	let dt = IsoDateTime(datetime());
	let json = to_value(dt).unwrap();
	let rendered = json.as_str().unwrap();
	assert!(rendered.contains('T') && rendered.ends_with('Z'), "got {rendered}");

	assert_eq!(to_value(IsoDuration(Duration::from_seconds(90).unwrap())).unwrap(), json!("PT1M30S"));
	assert_eq!(
		to_value(IsoDuration(Duration::new(14, 3, 3_661_000_000_000).unwrap())).unwrap(),
		json!("P1Y2M3DT1H1M1S")
	);
	assert_eq!(to_value(IsoDuration(Duration::zero())).unwrap(), json!("PT0S"));
}

#[test]
fn round_trips_through_serde() {
	let values: Vec<IsoDate> = vec![IsoDate(Date::from_ymd(2024, 3, 15).unwrap())];
	for v in values {
		let json = to_value(v).unwrap();
		assert_eq!(from_value::<IsoDate>(json).unwrap(), v);
	}

	let time = IsoTime(Time::from_hms_nano(14, 30, 15, 123_456_789).unwrap());
	assert_eq!(from_value::<IsoTime>(to_value(time).unwrap()).unwrap(), time);

	let dt = IsoDateTime(datetime());
	assert_eq!(from_value::<IsoDateTime>(to_value(dt).unwrap()).unwrap(), dt);

	for d in [
		IsoDuration(Duration::from_seconds(90).unwrap()),
		IsoDuration(Duration::new(14, 3, 3_661_000_000_000).unwrap()),
		IsoDuration(Duration::zero()),
	] {
		assert_eq!(from_value::<IsoDuration>(to_value(d).unwrap()).unwrap(), d);
	}
}

#[test]
fn try_from_value_delegates_to_inner_and_rejects_mismatch() {
	let dt = datetime();
	assert_eq!(IsoDateTime::try_from_value(&Value::DateTime(dt)).unwrap(), IsoDateTime(dt));

	let err = IsoDateTime::try_from_value(&Value::Date(Date::from_ymd(2024, 3, 15).unwrap())).unwrap_err();
	assert!(matches!(err, FromValueError::TypeMismatch { .. }), "a Date is not a DateTime");
}

#[test]
fn deserialize_rejects_malformed_input_without_panicking() {
	assert!(from_value::<IsoDate>(json!("not-a-date")).is_err());
	assert!(from_value::<IsoDuration>(json!("90s")).is_err());
	assert!(from_value::<IsoDateTime>(json!("2024-03-15")).is_err());
}
