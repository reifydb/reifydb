// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	shape::{RowFamily, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
};
use reifydb_value::{
	factory::time::at_nanos,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::{ValueType, interned::TypeRef, type_spec::TypeSpec},
	},
};

use super::*;

const ARRIVAL: i64 = 1_900_000_000_000_000_000;
const BLOCK_TIME: i64 = 1_700_000_000_000_000_000;

const CORRECTED_TIME: i64 = 1_650_000_000_000_000_000;

fn shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::of("signature", ValueType::Utf8),
			RowShapeField::of("block_time", ValueType::DateTime),
		],
	)
}

fn encoded_bytes(shape: &RowShape, block_time_nanos: i64) -> EncodedBytes {
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_value(&mut row, 0, &Value::Utf8("sig".to_string())).expect("test row value must encode");
	shape.set_value(&mut row, 1, &Value::DateTime(DateTime::from_nanos(block_time_nanos)))
		.expect("test row value must encode");
	row.freeze_bytes()
}

fn event() -> TimeSource {
	TimeSource::Event {
		ts: "block_time".to_string(),
	}
}

fn unwrapped(object: &str, time: &TimeSource, shape: &RowShape, row: &[u8], arrival_nanos: i64) -> i64 {
	RowTime::new(object, time, shape)
		.stamp(row, at_nanos(arrival_nanos))
		.expect("resolution must succeed")
		.to_nanos()
}

#[test]
fn an_event_time_object_stamps_time_from_the_declared_populator() {
	let shape = shape();

	let stamped = unwrapped("trades", &event(), &shape, &encoded_bytes(&shape, BLOCK_TIME), ARRIVAL);

	assert_eq!(stamped, BLOCK_TIME, "#time must come from block_time, not from the write clock");
}

#[test]
fn a_processing_time_object_stamps_time_from_arrival() {
	let shape = shape();

	let stamped = unwrapped("audit", &TimeSource::Processing, &shape, &encoded_bytes(&shape, BLOCK_TIME), ARRIVAL);

	assert_eq!(stamped, ARRIVAL);
}

#[test]
fn time_diverges_from_arrival_when_the_event_predates_the_write() {
	let shape = shape();

	let stamped = unwrapped("trades", &event(), &shape, &encoded_bytes(&shape, BLOCK_TIME), ARRIVAL);

	assert!(stamped < ARRIVAL, "a backfilled row's #time must predate its arrival");
	assert_eq!(ARRIVAL - stamped, 200_000_000_000_000_000);
}

#[test]
fn the_populator_is_resolved_by_name_not_by_index() {
	let shape = RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::of("block_time", ValueType::DateTime),
			RowShapeField::of("recorded_at", ValueType::DateTime),
		],
	);

	let mut r = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_value(&mut r, 0, &Value::DateTime(DateTime::from_nanos(BLOCK_TIME)))
		.expect("test row value must encode");
	shape.set_value(&mut r, 1, &Value::DateTime(DateTime::from_nanos(ARRIVAL)))
		.expect("test row value must encode");

	assert_eq!(unwrapped("trades", &event(), &shape, &r, 0), BLOCK_TIME);
}

#[test]
fn the_resolution_does_not_depend_on_the_object_kind() {
	let shape = shape();
	let r = encoded_bytes(&shape, BLOCK_TIME);

	for object in ["trades", "prices", "recent", "jobs"] {
		assert_eq!(
			unwrapped(object, &event(), &shape, &r, ARRIVAL),
			BLOCK_TIME,
			"{object} resolved differently"
		);
	}
}

#[test]
fn an_absent_populator_column_fails_the_write_instead_of_falling_back() {
	let shape = shape();
	let time = TimeSource::Event {
		ts: "no_such_column".to_string(),
	};

	let err = RowTime::new("trades", &time, &shape)
		.stamp(&encoded_bytes(&shape, BLOCK_TIME), at_nanos(ARRIVAL))
		.expect_err("an absent populator must not resolve");

	assert_eq!(err.diagnostic().code, "TIME_001");
}

#[test]
fn a_populator_that_is_not_a_datetime_fails_the_write() {
	let shape = shape();
	let time = TimeSource::Event {
		ts: "signature".to_string(),
	};

	let err = RowTime::new("trades", &time, &shape)
		.stamp(&encoded_bytes(&shape, BLOCK_TIME), at_nanos(ARRIVAL))
		.expect_err("a utf8 populator must not resolve");

	assert_eq!(err.diagnostic().code, "TIME_002");
}

#[test]
fn a_none_populator_fails_the_write() {
	let shape = shape();
	let mut r = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_value(&mut r, 0, &Value::Utf8("sig".to_string())).expect("test row value must encode");
	shape.set_none(&mut r, 1);

	let err = RowTime::new("trades", &event(), &shape)
		.stamp(&r, at_nanos(ARRIVAL))
		.expect_err("a none populator must not resolve");

	assert_eq!(err.diagnostic().code, "TIME_002");
}

type Outcome = std::result::Result<i64, (String, String)>;

fn outcome(result: Result<DateTime, ValueError>) -> Outcome {
	result.map(|time| time.to_nanos()).map_err(|err| {
		let diagnostic = err.diagnostic();
		(diagnostic.code, diagnostic.message)
	})
}

fn row_of(shape: &RowShape, values: &[Value]) -> Vec<u8> {
	match shape.family() {
		RowFamily::Table => {
			filled(shape, RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table(), values)
		}
		RowFamily::RingBuffer => filled(
			shape,
			RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_ringbuffer(),
			values,
		),
		RowFamily::Queue => {
			filled(shape, RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_queue(), values)
		}
		RowFamily::Series => {
			filled(shape, RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_series(), values)
		}
		family => panic!("no rows for {family:?}"),
	}
}

fn filled(shape: &RowShape, mut row: impl RowBuilder, values: &[Value]) -> Vec<u8> {
	for (index, value) in values.iter().enumerate() {
		match value {
			Value::None {
				..
			} => shape.set_none(&mut row, index),
			value => shape.set_value(&mut row, index, value).expect("test row value must encode"),
		}
	}
	row.as_slice().to_vec()
}

fn row_outcomes(object: &str, time: &TimeSource, shape: &RowShape, rows: &[Vec<Value>]) -> Vec<Outcome> {
	let times = RowTime::new(object, time, shape);
	rows.iter().map(|values| outcome(times.stamp(&row_of(shape, values), at_nanos(ARRIVAL)))).collect()
}

fn datetime(nanos: i64) -> Value {
	Value::DateTime(DateTime::from_nanos(nanos))
}

#[test]
fn the_row_resolver_answers_every_populator_case() {
	// pins #time per row for every populator case; a wrong field, a swallowed none or a dictionary id read as a
	// time fails it
	let none_text =
		"`trades.block_time` is the declared #time populator but holds None { inner: DateTime } on this row";
	for family in [RowFamily::Table, RowFamily::RingBuffer, RowFamily::Queue] {
		let shape = RowShape::new(
			family,
			vec![
				RowShapeField::of("signature", ValueType::Utf8),
				RowShapeField::of("block_time", ValueType::DateTime),
			],
		);
		let rows = vec![
			vec![Value::utf8("a"), datetime(BLOCK_TIME)],
			vec![Value::utf8("b"), Value::none()],
			vec![Value::utf8("c"), datetime(CORRECTED_TIME)],
		];
		assert_eq!(
			row_outcomes("trades", &event(), &shape, &rows),
			vec![Ok(BLOCK_TIME), Err(("TIME_002".to_string(), none_text.to_string())), Ok(CORRECTED_TIME)],
			"{family:?}"
		);
		let absent = row_outcomes(
			"trades",
			&TimeSource::Event {
				ts: "no_such_column".to_string(),
			},
			&shape,
			&rows,
		);
		assert!(absent.iter().all(|o| matches!(o, Err((code, _)) if code == "TIME_001")), "{absent:?}");
		assert_eq!(row_outcomes("audit", &TimeSource::Processing, &shape, &rows), vec![Ok(ARRIVAL); 3]);
	}

	let declared_before_key = RowShape::new(
		RowFamily::Series,
		vec![
			RowShapeField::of("k", ValueType::Int64),
			RowShapeField::of("at", ValueType::DateTime),
			RowShapeField::of("v", ValueType::Int32),
		],
	);
	let rows = vec![
		vec![Value::Int64(1), datetime(BLOCK_TIME), Value::Int32(7)],
		vec![Value::Int64(2), datetime(CORRECTED_TIME), Value::Int32(8)],
	];
	let at = TimeSource::Event {
		ts: "at".to_string(),
	};
	assert_eq!(row_outcomes("prices", &at, &declared_before_key, &rows), vec![Ok(BLOCK_TIME), Ok(CORRECTED_TIME)]);

	let key_is_populator = RowShape::new(
		RowFamily::Series,
		vec![RowShapeField::of("ts", ValueType::DateTime), RowShapeField::of("v", ValueType::Int32)],
	);
	let rows = vec![vec![datetime(BLOCK_TIME), Value::Int32(7)], vec![datetime(CORRECTED_TIME), Value::Int32(8)]];
	let ts = TimeSource::Event {
		ts: "ts".to_string(),
	};
	assert_eq!(row_outcomes("prices", &ts, &key_is_populator, &rows), vec![Ok(BLOCK_TIME), Ok(CORRECTED_TIME)]);

	let dictionary = RowShape::new(
		RowFamily::Table,
		vec![RowShapeField::new(
			"at",
			TypeConstraint::dictionary(
				DictionaryId(1),
				ValueType::Uint32,
				TypeSpec::bare(ValueType::DateTime),
			),
		)],
	);
	let ids = [DictionaryEntryId::U32(1), DictionaryEntryId::U32(2)];
	let rows: Vec<Vec<Value>> = ids.iter().map(|id| vec![id.to_value(TypeRef::DATETIME)]).collect();
	let found = ids.map(|id| {
		format!(
			"`trades.at` is the declared #time populator but holds {:?} on this row",
			id.to_value(TypeRef::DATETIME)
		)
	});
	assert_eq!(
		row_outcomes("trades", &at, &dictionary, &rows),
		found.iter().map(|text| Err(("TIME_002".to_string(), text.clone()))).collect::<Vec<_>>()
	);
}
