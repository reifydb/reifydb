// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	blob::Blob,
	date::Date,
	datetime::DateTime,
	dictionary::DictionaryEntryId,
	duration::Duration,
	time::Time,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::*;

#[test]
fn none_renders_as_none() {
	assert_eq!(render_value(&Value::none()).unwrap(), "none");
}

#[test]
fn booleans_render_unquoted() {
	assert_eq!(render_value(&Value::Bool(true)).unwrap(), "true");
	assert_eq!(render_value(&Value::Bool(false)).unwrap(), "false");
}

#[test]
fn integers_render_as_decimal_including_negatives() {
	assert_eq!(render_value(&Value::Int32(-100)).unwrap(), "-100");
	assert_eq!(render_value(&Value::Int8(i8::MIN)).unwrap(), "-128");
	assert_eq!(render_value(&Value::Uint64(u64::MAX)).unwrap(), "18446744073709551615");
}

#[test]
fn finite_floats_render_and_non_finite_fails_loud() {
	assert_eq!(render_value(&Value::float64(0.0)).unwrap(), "0");
	assert_eq!(render_value(&Value::float64(-2.5)).unwrap(), "-2.5");
	assert_eq!(render_value(&Value::float64(f64::INFINITY)), Err(RenderError::NonFiniteFloat));
	assert_eq!(render_value(&Value::float32(f32::NEG_INFINITY)), Err(RenderError::NonFiniteFloat));
}

#[test]
fn text_quote_selection_and_unrepresentable() {
	assert_eq!(render_value(&Value::Utf8("Alice".to_string())).unwrap(), "'Alice'");
	assert_eq!(render_value(&Value::Utf8(String::new())).unwrap(), "''");
	assert_eq!(render_value(&Value::Utf8("it's".to_string())).unwrap(), "\"it's\"");
	assert_eq!(render_value(&Value::Utf8("say \"hi\"".to_string())).unwrap(), "'say \"hi\"'");
	assert_eq!(render_value(&Value::Utf8("both ' and \"".to_string())), Err(RenderError::UnrepresentableText));
}

#[test]
fn temporals_render_with_at_prefix() {
	assert_eq!(render_value(&Value::Date(Date::from_ymd(2024, 3, 15).unwrap())).unwrap(), "@2024-03-15");
	assert_eq!(
		render_value(&Value::Time(Time::from_hms_nano(14, 30, 15, 123_456_789).unwrap())).unwrap(),
		"@14:30:15.123456789"
	);
	let dt = render_value(&Value::DateTime(DateTime::from_epoch_secs(1_700_000_000).unwrap())).unwrap();
	assert!(dt.starts_with("@") && dt.contains('T') && dt.ends_with('Z'), "got {dt}");
}

#[test]
fn durations_render_as_iso_with_at_prefix() {
	assert_eq!(render_value(&Value::Duration(Duration::from_seconds(90).unwrap())).unwrap(), "@PT1M30S");
	assert_eq!(
		render_value(&Value::Duration(Duration::new(14, 3, 3_661_000_000_000).unwrap())).unwrap(),
		"@P1Y2M3DT1H1M1S"
	);
	assert_eq!(render_value(&Value::Duration(Duration::zero()).clone()).unwrap(), "@PT0S");
}

#[test]
fn blob_renders_as_hex_constructor() {
	assert_eq!(
		render_value(&Value::Blob(Blob::from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]))).unwrap(),
		"blob::hex('deadbeef')"
	);
	assert_eq!(render_value(&Value::Blob(Blob::empty())).unwrap(), "blob::hex('')");
}

#[test]
fn dictionary_id_value_is_rejected_since_scans_decode() {
	let _ = ValueType::DictionaryId;
	assert!(matches!(
		render_value(&Value::dictionary_id(DictionaryEntryId::U8(1), TypeSpec::bare(ValueType::Utf8))),
		Err(RenderError::Unsupported(_))
	));
}
