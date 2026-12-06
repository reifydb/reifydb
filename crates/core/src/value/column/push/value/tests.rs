// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::{
		dictionary_array,
		temporal_array::{dates, datetimes, durations, times},
		uuid_array::{identity_ids, uuid4s, uuid7s},
		wide_int_array::wides,
	},
	date::Date,
	datetime::DateTime,
	dictionary::DictionaryEntryId,
	duration::Duration,
	identity::IdentityId,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::ValueType,
};

use crate::value::column::{builder::ColumnBuilder, factory};

fn builder_of(column: (FieldRef, ArrayRef)) -> ColumnBuilder {
	ColumnBuilder::from_view(&ColumnView::try_from(&column).unwrap())
}

fn view(column: &(FieldRef, ArrayRef)) -> ColumnView<'_> {
	ColumnView::try_from(column).unwrap()
}

fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
	let mock = MockClock::from_millis(1000);
	let clock = Clock::Mock(mock.clone());
	let rng = Rng::seeded(42);
	(mock, clock, rng)
}

#[test]
fn test_bool() {
	let mut col = builder_of(factory::bool("c", vec![true]));
	col.push_value(Value::Bool(false));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Bool(container) = col.data else {
		panic!("Expected Bool");
	};
	assert_eq!(container.values().iter().collect::<Vec<_>>(), vec![true, false]);
}

#[test]
fn test_undefined_bool() {
	let mut col = builder_of(factory::bool("c", vec![true]));
	col.push_value(Value::none());

	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_bool() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Bool, 2));
	col.push_value(Value::Bool(true));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 3);
	assert!(!col.is_defined(0));
	assert!(!col.is_defined(1));
	assert!(col.is_defined(2));
	assert_eq!(col.get_value(2), Value::Bool(true));
}

#[test]
fn test_float32() {
	let mut col = builder_of(factory::float32("c", vec![1.0]));
	col.push_value(Value::Float32(OrderedF32::try_from(2.0).unwrap()));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Float32(container) = col.data else {
		panic!("Expected Float32");
	};
	assert_eq!(&container.values()[..], &[1.0, 2.0]);
}

#[test]
fn test_undefined_float32() {
	let mut col = builder_of(factory::float32("c", vec![1.0]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_float32() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Float32, 1));
	col.push_value(Value::Float32(OrderedF32::try_from(3.14).unwrap()));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
}

#[test]
fn test_float64() {
	let mut col = builder_of(factory::float64("c", vec![1.0]));
	col.push_value(Value::Float64(OrderedF64::try_from(2.0).unwrap()));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Float64(container) = col.data else {
		panic!("Expected Float64");
	};
	assert_eq!(&container.values()[..], &[1.0, 2.0]);
}

#[test]
fn test_undefined_float64() {
	let mut col = builder_of(factory::float64("c", vec![1.0]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_float64() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Float64, 1));
	col.push_value(Value::Float64(OrderedF64::try_from(2.718).unwrap()));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
}

#[test]
fn test_int1() {
	let mut col = builder_of(factory::int1("c", vec![1]));
	col.push_value(Value::Int1(2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Int1(container) = col.data else {
		panic!("Expected Int1");
	};
	assert_eq!(&container.values()[..], &[1, 2]);
}

#[test]
fn test_undefined_int1() {
	let mut col = builder_of(factory::int1("c", vec![1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_int1() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Int1, 1));
	col.push_value(Value::Int1(5));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Int1(5));
}

#[test]
fn test_int16() {
	let mut col = builder_of(factory::int16("c", vec![1]));
	col.push_value(Value::Int16(3));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Int16(container) = col.data else {
		panic!("Expected Int16");
	};
	assert_eq!(&container.values()[..], &[1, 3]);
}

#[test]
fn test_undefined_int16() {
	let mut col = builder_of(factory::int16("c", vec![1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_int16() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Int16, 1));
	col.push_value(Value::Int16(10));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Int16(10));
}

#[test]
fn test_int32() {
	let mut col = builder_of(factory::int32("c", vec![10]));
	col.push_value(Value::Int32(20));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Int32(container) = col.data else {
		panic!("Expected Int32");
	};
	assert_eq!(&container.values()[..], &[10, 20]);
}

#[test]
fn test_undefined_int32() {
	let mut col = builder_of(factory::int32("c", vec![10]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_int32() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Int32, 1));
	col.push_value(Value::Int32(20));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Int32(20));
}

#[test]
fn test_int64() {
	let mut col = builder_of(factory::int64("c", vec![100]));
	col.push_value(Value::Int64(200));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Int64(container) = col.data else {
		panic!("Expected Int64");
	};
	assert_eq!(&container.values()[..], &[100, 200]);
}

#[test]
fn test_undefined_int64() {
	let mut col = builder_of(factory::int64("c", vec![100]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_int64() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Int64, 1));
	col.push_value(Value::Int64(30));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Int64(30));
}

#[test]
fn test_int128() {
	let mut col = builder_of(factory::int128("c", vec![1000]));
	col.push_value(Value::Int128(2000));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Int128(container) = col.data else {
		panic!("Expected Int128");
	};
	assert_eq!(wides::<i128>(container), [1000, 2000]);
}

#[test]
fn test_undefined_int128() {
	let mut col = builder_of(factory::int128("c", vec![1000]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_int128() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Int128, 1));
	col.push_value(Value::Int128(40));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Int128(40));
}

#[test]
fn test_uint1() {
	let mut col = builder_of(factory::uint1("c", vec![1]));
	col.push_value(Value::Uint1(2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Uint1(container) = col.data else {
		panic!("Expected Uint1");
	};
	assert_eq!(&container.values()[..], &[1, 2]);
}

#[test]
fn test_undefined_uint1() {
	let mut col = builder_of(factory::uint1("c", vec![1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_uint1() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Uint1, 1));
	col.push_value(Value::Uint1(1));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Uint1(1));
}

#[test]
fn test_uint16() {
	let mut col = builder_of(factory::uint16("c", vec![10]));
	col.push_value(Value::Uint16(20));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Uint16(container) = col.data else {
		panic!("Expected Uint16");
	};
	assert_eq!(&container.values()[..], &[10, 20]);
}

#[test]
fn test_undefined_uint16() {
	let mut col = builder_of(factory::uint16("c", vec![10]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_uint16() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Uint16, 1));
	col.push_value(Value::Uint16(2));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Uint16(2));
}

#[test]
fn test_uint32() {
	let mut col = builder_of(factory::uint32("c", vec![100]));
	col.push_value(Value::Uint32(200));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Uint32(container) = col.data else {
		panic!("Expected Uint32");
	};
	assert_eq!(&container.values()[..], &[100, 200]);
}

#[test]
fn test_undefined_uint32() {
	let mut col = builder_of(factory::uint32("c", vec![100]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_uint32() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Uint32, 1));
	col.push_value(Value::Uint32(3));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Uint32(3));
}

#[test]
fn test_uint64() {
	let mut col = builder_of(factory::uint64("c", vec![1000]));
	col.push_value(Value::Uint64(2000));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Uint64(container) = col.data else {
		panic!("Expected Uint64");
	};
	assert_eq!(&container.values()[..], &[1000, 2000]);
}

#[test]
fn test_undefined_uint64() {
	let mut col = builder_of(factory::uint64("c", vec![1000]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_uint64() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Uint64, 1));
	col.push_value(Value::Uint64(4));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Uint64(4));
}

#[test]
fn test_uint128() {
	let mut col = builder_of(factory::uint128("c", vec![10000]));
	col.push_value(Value::Uint128(20000));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Uint128(container) = col.data else {
		panic!("Expected Uint128");
	};
	assert_eq!(wides::<u128>(container), [10000, 20000]);
}

#[test]
fn test_undefined_uint128() {
	let mut col = builder_of(factory::uint128("c", vec![10000]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_uint128() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Uint128, 1));
	col.push_value(Value::Uint128(5));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Uint128(5));
}

#[test]
fn test_utf8() {
	let mut col = builder_of(factory::utf8("c", vec!["hello".to_string()]));
	col.push_value(Value::Utf8("world".to_string()));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Utf8 {
		container,
		..
	} = col.data
	else {
		panic!("Expected Utf8");
	};
	let collected: Vec<&str> = (0..container.len()).map(|i| container.value(i)).collect();
	assert_eq!(collected, vec!["hello", "world"]);
}

#[test]
fn test_undefined_utf8() {
	let mut col = builder_of(factory::utf8("c", vec!["hello".to_string()]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_utf8() {
	let mut col = builder_of(factory::none_typed("c", ValueType::Utf8, 1));
	col.push_value(Value::Utf8("ok".to_string()));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Utf8("ok".to_string()));
}

#[test]
fn test_undefined() {
	let mut col = builder_of(factory::int16("c", vec![1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_date() {
	let date1 = Date::from_ymd(2023, 1, 1).unwrap();
	let date2 = Date::from_ymd(2023, 12, 31).unwrap();
	let mut col = builder_of(factory::date("c", vec![date1]));
	col.push_value(Value::Date(date2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Date(container) = col.data else {
		panic!("Expected Date");
	};
	assert_eq!(dates(container), &[date1, date2]);
}

#[test]
fn test_undefined_date() {
	let date1 = Date::from_ymd(2023, 1, 1).unwrap();
	let mut col = builder_of(factory::date("c", vec![date1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_date() {
	let date = Date::from_ymd(2023, 6, 15).unwrap();
	let mut col = builder_of(factory::none_typed("c", ValueType::Date, 1));
	col.push_value(Value::Date(date));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Date(date));
}

#[test]
fn test_datetime() {
	let dt1 = DateTime::from_epoch_secs(1672531200).unwrap();
	let dt2 = DateTime::from_epoch_secs(1704067200).unwrap();
	let mut col = builder_of(factory::datetime("c", vec![dt1]));
	col.push_value(Value::DateTime(dt2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::DateTime(container) = col.data else {
		panic!("Expected DateTime");
	};
	assert_eq!(datetimes(container), &[dt1, dt2]);
}

#[test]
fn test_undefined_datetime() {
	let dt1 = DateTime::from_epoch_secs(1672531200).unwrap();
	let mut col = builder_of(factory::datetime("c", vec![dt1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_datetime() {
	let dt = DateTime::from_epoch_secs(1672531200).unwrap();
	let mut col = builder_of(factory::none_typed("c", ValueType::DateTime, 1));
	col.push_value(Value::DateTime(dt));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::DateTime(dt));
}

#[test]
fn test_time() {
	let time1 = Time::from_hms(12, 30, 0).unwrap();
	let time2 = Time::from_hms(18, 45, 30).unwrap();
	let mut col = builder_of(factory::time("c", vec![time1]));
	col.push_value(Value::Time(time2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Time(container) = col.data else {
		panic!("Expected Time");
	};
	assert_eq!(times(container), &[time1, time2]);
}

#[test]
fn test_undefined_time() {
	let time1 = Time::from_hms(12, 30, 0).unwrap();
	let mut col = builder_of(factory::time("c", vec![time1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_time() {
	let time = Time::from_hms(15, 20, 10).unwrap();
	let mut col = builder_of(factory::none_typed("c", ValueType::Time, 1));
	col.push_value(Value::Time(time));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Time(time));
}

#[test]
fn test_duration() {
	let duration1 = Duration::from_days(30).unwrap();
	let duration2 = Duration::from_hours(24).unwrap();
	let mut col = builder_of(factory::duration("c", vec![duration1]));
	col.push_value(Value::Duration(duration2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Duration(container) = col.data else {
		panic!("Expected Duration");
	};
	assert_eq!(durations(container), &[duration1, duration2]);
}

#[test]
fn test_undefined_duration() {
	let duration1 = Duration::from_days(30).unwrap();
	let mut col = builder_of(factory::duration("c", vec![duration1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_duration() {
	let duration = Duration::from_minutes(90).unwrap();
	let mut col = builder_of(factory::none_typed("c", ValueType::Duration, 1));
	col.push_value(Value::Duration(duration));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Duration(duration));
}

#[test]
fn test_identity_id() {
	let (mock, clock, rng) = test_clock_and_rng();
	let id1 = IdentityId::generate(&clock, &rng);
	mock.advance_millis(1);
	let id2 = IdentityId::generate(&clock, &rng);
	let mut col = builder_of(factory::identity_id("c", vec![id1]));
	col.push_value(Value::IdentityId(id2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::IdentityId(container) = col.data else {
		panic!("Expected IdentityId");
	};
	assert_eq!(identity_ids(container), &[id1, id2]);
}

#[test]
fn test_undefined_identity_id() {
	let (_, clock, rng) = test_clock_and_rng();
	let id1 = IdentityId::generate(&clock, &rng);
	let mut col = builder_of(factory::identity_id("c", vec![id1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_identity_id() {
	let (_, clock, rng) = test_clock_and_rng();
	let id = IdentityId::generate(&clock, &rng);
	let mut col = builder_of(factory::none_typed("c", ValueType::IdentityId, 1));
	col.push_value(Value::IdentityId(id));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::IdentityId(id));
}

#[test]
fn test_uuid4() {
	let uuid1 = Uuid4::generate();
	let uuid2 = Uuid4::generate();
	let mut col = builder_of(factory::uuid4("c", vec![uuid1]));
	col.push_value(Value::Uuid4(uuid2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Uuid4(container) = col.data else {
		panic!("Expected Uuid4");
	};
	assert_eq!(uuid4s(container), &[uuid1, uuid2]);
}

#[test]
fn test_undefined_uuid4() {
	let uuid1 = Uuid4::generate();
	let mut col = builder_of(factory::uuid4("c", vec![uuid1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_uuid4() {
	let uuid = Uuid4::generate();
	let mut col = builder_of(factory::none_typed("c", ValueType::Uuid4, 1));
	col.push_value(Value::Uuid4(uuid));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Uuid4(uuid));
}

#[test]
fn test_uuid7() {
	let (mock, clock, rng) = test_clock_and_rng();
	let uuid1 = Uuid7::generate(&clock, &rng);
	mock.advance_millis(1);
	let uuid2 = Uuid7::generate(&clock, &rng);
	let mut col = builder_of(factory::uuid7("c", vec![uuid1]));
	col.push_value(Value::Uuid7(uuid2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::Uuid7(container) = col.data else {
		panic!("Expected Uuid7");
	};
	assert_eq!(uuid7s(container), &[uuid1, uuid2]);
}

#[test]
fn test_undefined_uuid7() {
	let (_, clock, rng) = test_clock_and_rng();
	let uuid1 = Uuid7::generate(&clock, &rng);
	let mut col = builder_of(factory::uuid7("c", vec![uuid1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_uuid7() {
	let (_, clock, rng) = test_clock_and_rng();
	let uuid = Uuid7::generate(&clock, &rng);
	let mut col = builder_of(factory::none_typed("c", ValueType::Uuid7, 1));
	col.push_value(Value::Uuid7(uuid));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Uuid7(uuid));
}

#[test]
fn test_dictionary_id() {
	let e1 = DictionaryEntryId::U4(10);
	let e2 = DictionaryEntryId::U4(20);
	let mut col = builder_of(factory::dictionary_id("c", vec![e1]));
	col.push_value(Value::DictionaryId(e2));
	let col = col.finish("c");
	let col = view(&col);
	let ViewData::DictionaryId {
		container,
		..
	} = col.data
	else {
		panic!("Expected DictionaryId");
	};
	assert_eq!(dictionary_array::iter(container).collect::<Vec<_>>(), &[e1, e2]);
}

#[test]
fn test_undefined_dictionary_id() {
	let e1 = DictionaryEntryId::U4(10);
	let mut col = builder_of(factory::dictionary_id("c", vec![e1]));
	col.push_value(Value::none());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(col.is_defined(0));
	assert!(!col.is_defined(1));
}

#[test]
fn test_push_value_to_none_dictionary_id() {
	let e = DictionaryEntryId::U4(42);
	let mut col = builder_of(factory::none_typed("c", ValueType::DictionaryId, 1));
	col.push_value(Value::DictionaryId(e));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::DictionaryId(e));
}

#[test]
fn test_push_value_to_none_list() {
	let list = Value::List(vec![Value::Int32(1), Value::Int32(2)]);
	let mut col = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Any)), 2);
	col.push_none();
	col.push_value(list.clone());
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Any(Box::new(list)));
}

#[test]
fn test_push_value_to_none_type() {
	let mut col = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Any)), 2);
	col.push_none();
	col.push_value(Value::Type(ValueType::Int32));
	let col = col.finish("c");
	let col = view(&col);
	assert_eq!(col.len(), 2);
	assert!(!col.is_defined(0));
	assert!(col.is_defined(1));
	assert_eq!(col.get_value(1), Value::Any(Box::new(Value::Type(ValueType::Int32))));
}
