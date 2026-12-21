// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{RINGBUFFER_HEADER_SIZE, RowBuilder, SHAPE_HEADER_SIZE},
	ringbuffer::EncodedRingBufferRow,
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
};
use reifydb_value::value::{datetime::DateTime, value_type::ValueType};

fn shape() -> RegisteredRowShape {
	RegisteredRowShape::new(
		RowShape::new(
			RowFamily::RingBuffer,
			vec![RowShapeField::of("id", ValueType::Int32), RowShapeField::of("payload", ValueType::Int32)],
		),
		RowShapeId(7),
	)
}

#[test]
fn the_ringbuffer_header_is_the_source_header_plus_the_sequence() {
	// Borrowing the plain source width would read the #sequence bytes as the bitvec and shift every field.
	assert_eq!(shape().header_size(), RINGBUFFER_HEADER_SIZE);
	assert_eq!(shape().header_size(), SHAPE_HEADER_SIZE + 8);
	assert_eq!(shape().header_size(), 21);
}

#[test]
fn the_sequence_round_trips_and_leaves_the_stamps_and_fields_alone() {
	// The sequence slot sits between the flags byte and the bitvec, so a wrong offset clobbers a stamp or a field.
	let shape = shape();
	let mut row = shape.allocate_ringbuffer();
	row.set_time(DateTime::from_millis(333));
	shape.set::<i32>(&mut row, 0, 7);
	shape.set::<i32>(&mut row, 1, -7);
	row.set_sequence(u64::MAX - 1);

	let frozen = row.freeze_bytes();
	let typed = EncodedRingBufferRow::view(&frozen);

	assert_eq!(typed.sequence(), u64::MAX - 1);
	assert_eq!(shape.sequence(&frozen), u64::MAX - 1);
	assert_eq!(shape.time(typed.as_slice()), Some(DateTime::from_millis(333)));
	assert_eq!(shape.get::<i32>(&frozen, 0), 7);
	assert_eq!(shape.get::<i32>(&frozen, 1), -7);
}

#[test]
fn the_typed_view_reads_the_stamps_the_builder_wrote() {
	let shape = shape();
	let mut row = shape.allocate_ringbuffer();
	row.set_time(DateTime::from_millis(333));

	let frozen = row.freeze_bytes();
	let typed = EncodedRingBufferRow::view(&frozen);

	assert_eq!(shape.time(typed.as_slice()), Some(DateTime::from_millis(333)));
	assert_eq!(typed.shape_id(), shape.id());
}

#[test]
fn the_typed_definedness_agrees_with_the_shape() {
	// A header width disagreeing with the shape's reads a field byte as a validity bit.
	let shape = shape();
	let mut row = shape.allocate_ringbuffer();
	shape.set::<i32>(&mut row, 1, 9);

	let frozen = row.freeze_bytes();
	let typed = EncodedRingBufferRow::view(&frozen);

	for index in 0..shape.field_count() {
		assert_eq!(typed.is_defined(index), shape.is_defined(&frozen, index), "field {index} disagrees");
	}
	assert!(typed.is_defined(1));
	assert!(!typed.is_defined(0));
}

#[test]
fn the_body_begins_where_the_bitvec_begins() {
	// body() slices at its own constant, so a wrong one hands out header bytes as row content.
	let shape = shape();
	let mut row = shape.allocate_ringbuffer();
	shape.set::<i32>(&mut row, 0, 7);

	let frozen = row.freeze_bytes();
	let typed = EncodedRingBufferRow::view(&frozen);

	assert_eq!(typed.body().len(), frozen.len() - RINGBUFFER_HEADER_SIZE);
	assert_eq!(typed.body(), &frozen.as_slice()[shape.header_size()..]);
}

#[test]
fn thawing_a_stored_row_keeps_its_time() {
	// An update rewrites a row in place, so a re-stamped #time would make an updated row look new.
	let shape = shape();
	let mut row = shape.allocate_ringbuffer();
	row.set_time(DateTime::from_millis(10));
	shape.set::<i32>(&mut row, 0, 1);
	shape.set::<i32>(&mut row, 1, 2);
	let frozen = row.freeze();

	let mut thawed = frozen.thaw();
	shape.set::<i32>(&mut thawed, 1, 3);
	let refrozen = thawed.freeze();

	assert_eq!(shape.time(refrozen.as_slice()), Some(DateTime::from_millis(10)));
	assert_eq!(shape.get::<i32>(refrozen.as_slice(), 0), 1, "an untouched column must survive the rewrite");
	assert_eq!(shape.get::<i32>(refrozen.as_slice(), 1), 3);
	assert_eq!(refrozen.shape_id(), shape.id());
}

#[test]
#[should_panic(expected = "allocate_ringbuffer on a shape of another family")]
fn a_shape_of_another_family_cannot_allocate_a_ringbuffer_row() {
	// A table header is 8 bytes narrower, so a ring buffer reader would take field bytes for #sequence.
	RegisteredRowShape::new(
		RowShape::new(RowFamily::Table, vec![RowShapeField::of("id", ValueType::Int32)]),
		RowShapeId(7),
	)
	.allocate_ringbuffer();
}
