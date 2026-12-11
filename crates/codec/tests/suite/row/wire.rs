// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use postcard::to_allocvec;
use reifydb_codec::{
	error::DecodeError,
	row::{
		shape::{Inner, RowFamily, RowShape, RowShapeField, fingerprint::compute_fingerprint},
		view::{Row, RowOverlayIndex, RowSlot},
		wire::{decode_rows, encode_rows},
	},
};
use reifydb_value::value::{
	Value, blob::Blob, constraint::TypeConstraint, datetime::DateTime, decimal::Decimal, uuid::Uuid7,
	value_type::ValueType,
};
use smallvec::SmallVec;
use uuid::Uuid;

fn pod_shape() -> RowShape {
	RowShape::new(
		RowFamily::Pod,
		vec![
			RowShapeField::unconstrained("x", ValueType::Int32),
			RowShapeField::unconstrained("y", ValueType::Int32),
		],
	)
}

fn table_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::unconstrained("name", ValueType::Utf8),
			RowShapeField::new("maybe", TypeConstraint::unconstrained(ValueType::Int64).optional_if(true)),
			RowShapeField::unconstrained("blob", ValueType::Blob),
			RowShapeField::unconstrained("amount", ValueType::DECIMAL),
			RowShapeField::unconstrained("at", ValueType::DateTime),
			RowShapeField::unconstrained("id", ValueType::Uuid7),
		],
	)
}

fn row(values: Vec<Value>) -> Row {
	Row::new(SmallVec::new(), SmallVec::from_vec(values))
}

fn pod_row(i: i32) -> Row {
	row(vec![Value::Int32(i), Value::Int32(-i)])
}

fn table_row(i: u64) -> Row {
	let maybe = match i % 3 {
		0 => Value::none_of(ValueType::Int64),
		_ => Value::Int64(i as i64 * -7),
	};
	row(vec![
		Value::Utf8(format!("name-{i}")),
		maybe,
		Value::Blob(Blob::new(vec![i as u8, 0xff, 0x00])),
		Value::Decimal(Decimal::from_str(&format!("{i}.25")).unwrap()),
		Value::DateTime(DateTime::from_nanos(1_700_000_000_000_000_000 + i as i64)),
		Value::Uuid7(Uuid7(Uuid::from_u128(0x0123_4567_89ab_7def_8000_0000_0000_0000 + u128::from(i)))),
	])
}

fn values(shape: &RowShape, row: &Row) -> Vec<Value> {
	(0..shape.field_count()).map(|i| row.value(overlay_slot(i))).collect()
}

fn assert_round_trip(shape: &RowShape, rows: &[Row]) {
	let bytes = encode_rows(shape, rows).unwrap();
	let (decoded_shape, decoded_rows) = decode_rows(&bytes).unwrap();
	assert_eq!(&decoded_shape, shape);
	assert_eq!(decoded_rows.len(), rows.len());
	for (index, (want, got)) in rows.iter().zip(decoded_rows.iter()).enumerate() {
		assert_eq!(values(shape, want), values(&decoded_shape, got), "row {index}");
	}
	assert_eq!(
		encode_rows(&decoded_shape, &decoded_rows).unwrap(),
		bytes,
		"decoded rows must re-encode to the same bytes"
	);
}

#[test]
fn pod_shape_round_trips_one_row() {
	// A field written at the wrong offset or read through the wrong slot would hand back another number.
	assert_round_trip(&pod_shape(), &[pod_row(10)]);
}

#[test]
fn pod_shape_round_trips_a_thousand_rows() {
	// Rows sharing one buffer or one builder would leak values from one row into the next.
	let rows: Vec<Row> = (0..1_000).map(pod_row).collect();
	assert_round_trip(&pod_shape(), &rows);
}

#[test]
fn table_shape_round_trips_one_row_of_every_kind() {
	// Dynamic fields (utf8, blob) and wide fields (decimal, uuid7) are where a slot mix-up first shows.
	assert_round_trip(&table_shape(), &[table_row(1)]);
}

#[test]
fn table_shape_round_trips_a_thousand_rows_with_none_cells() {
	// A none cell must come back none, not as the zero bytes left in its slot.
	let rows: Vec<Row> = (0..1_000).map(table_row).collect();
	assert_round_trip(&table_shape(), &rows);
	let (_, decoded) = decode_rows(&encode_rows(&table_shape(), &rows).unwrap()).unwrap();
	assert!(!decoded[0].is_defined(overlay_slot(1)));
	assert_eq!(decoded[0].value(overlay_slot(1)), Value::none_of(ValueType::Int64));
	assert_eq!(decoded[1].i64(overlay_slot(1)), Some(-7));
}

#[test]
fn zero_rows_keep_the_shape() {
	// An empty answer must still carry its columns, or the caller cannot type an empty result.
	for shape in [pod_shape(), table_shape()] {
		let (decoded_shape, decoded_rows) = decode_rows(&encode_rows(&shape, &[]).unwrap()).unwrap();
		assert_eq!(decoded_shape, shape);
		assert!(decoded_rows.is_empty());
	}
}

#[test]
fn every_truncated_buffer_is_an_error() {
	// A short buffer decoded as fewer rows or fewer fields would silently drop part of the answer.
	let rows: Vec<Row> = (0..3).map(table_row).collect();
	let bytes = encode_rows(&table_shape(), &rows).unwrap();
	for cut in 0..bytes.len() {
		assert!(decode_rows(&bytes[..cut]).is_err(), "a buffer cut at {cut} of {} decoded", bytes.len());
	}
}

#[test]
fn a_row_shorter_than_its_shape_is_an_error() {
	// Reading fields past the end of a short row would panic or read another row's bytes.
	let shape = table_shape();
	let inner: &Inner = &shape;
	let short = vec![0u8; shape.total_static_size() - 1];
	let bytes = to_allocvec(&(inner, vec![short])).unwrap();
	assert_eq!(
		decode_rows(&bytes).unwrap_err(),
		DecodeError::UnexpectedEof {
			expected: shape.total_static_size(),
			available: shape.total_static_size() - 1,
		}
	);
}

#[test]
fn decoded_shape_keeps_the_fingerprint_of_n_fields() {
	// A fingerprint recomputed or dropped on decode would no longer match the shape the rows were written with.
	for count in [1usize, 8, 9, 40] {
		let fields: Vec<RowShapeField> =
			(0..count).map(|i| RowShapeField::unconstrained(format!("f{i}"), ValueType::Int64)).collect();
		let shape = RowShape::new(RowFamily::Pod, fields);
		let rows = vec![row((0..count).map(|i| Value::Int64(i as i64)).collect())];
		let (decoded, decoded_rows) = decode_rows(&encode_rows(&shape, &rows).unwrap()).unwrap();
		assert_eq!(decoded.fingerprint(), shape.fingerprint(), "{count} fields");
		assert_eq!(
			compute_fingerprint(decoded.family(), decoded.fields()),
			shape.fingerprint(),
			"{count} fields"
		);
		assert_eq!(decoded.field_count(), count);
		assert_eq!(values(&decoded, &decoded_rows[0]), values(&shape, &rows[0]));
	}
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}
