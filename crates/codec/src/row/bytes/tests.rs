// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	encoding::LeBytes,
	factory::time::at_nanos,
	value::{datetime::DateTime, value_type::ValueType},
};

use crate::row::{
	bytes::{
		HAS_NOT_BEFORE, HAS_TIME, RowBuilder, SHAPE_HEADER_SIZE, SHAPE_ID_SIZE, TIME_OFFSET, read_not_before,
		read_shape_id, read_storage_time, write_not_before, write_shape_id, write_storage_time,
	},
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
};

fn shape(field_count: usize) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		(0..field_count).map(|i| RowShapeField::of(format!("f{i}"), ValueType::Uint64)).collect(),
	)
}

#[test]
fn time_survives_a_verbatim_rewrite() {
	let shape = shape(1);
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set::<u64>(&mut row, 0, 7u64);
	row.set_time(at_nanos(1_000));

	shape.set::<u64>(&mut row, 0, 99u64);

	assert_eq!(shape.get::<u64>(&row, 0), 99, "the rewrite replaces the field");
	assert_eq!(shape.time(row.as_slice()), Some(at_nanos(1_000)), "#time is propagated, never re-stamped locally");
}

#[test]
fn the_header_slots_end_before_the_bitvec_begins() {
	assert_eq!(TIME_OFFSET, SHAPE_ID_SIZE, "the time slot starts where the shape id ends");
	assert_eq!(
		SHAPE_HEADER_SIZE,
		TIME_OFFSET + DateTime::ENCODED_SIZE,
		"the bitvec must start right after the time slot, with no flags byte between"
	);

	let shape = shape(9);
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();

	for i in 0..9 {
		shape.set::<u64>(&mut row, i, (i as u64 + 1) * 1_000);
	}
	row.set_time(DateTime::MAX);

	for i in 0..9 {
		assert_eq!(shape.get::<u64>(&row, i), (i as u64 + 1) * 1_000, "field {i} misread");
		assert!(row.is_defined(i), "field {i} lost its definedness bit to a header write");
	}
	assert_eq!(shape.time(row.as_slice()), Some(DateTime::MAX));
}

#[test]
fn a_row_that_was_never_stamped_carries_no_time() {
	let shape = shape(3);
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();

	assert_eq!(shape.time(&row), None, "a freshly allocated row carries no #time");

	shape.set::<u64>(&mut row, 0, 7u64);

	assert_eq!(shape.time(&row), None, "writing fields must not conjure a #time");
	assert_eq!(shape.time(row.clone().freeze().as_slice()), None, "absence must survive the freeze");
}

#[test]
fn an_epoch_stamp_is_a_real_time_not_an_absence() {
	let shape = shape(1);
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	row.set_time(DateTime::EPOCH);

	assert_eq!(shape.time(row.as_slice()), Some(DateTime::EPOCH));
	assert_ne!(shape.time(row.as_slice()), None, "an explicitly stamped epoch is present, not absent");
}

#[test]
fn stamping_time_leaves_every_other_flag_bit_clear() {
	// the largest id fills every id bit, so any spill from the id write lands in the flag bits
	let shape = shape(4);
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId::MAX).allocate_table();
	let word = |row: &[u8]| u32::from_le_bytes(row[0..SHAPE_ID_SIZE].try_into().unwrap());

	assert_eq!(word(row.as_slice()) & !RowShapeId::MAX.0, 0, "allocation must leave both flag bits clear");

	row.set_time(at_nanos(5));
	assert_eq!(word(row.as_slice()) & !RowShapeId::MAX.0, HAS_TIME, "set_time must touch only its own bit");

	shape.set::<u64>(&mut row, 3, 42u64);
	assert_eq!(
		word(row.as_slice()) & !RowShapeId::MAX.0,
		HAS_TIME,
		"no other header or field write may reach the flag bits"
	);
	assert_eq!(read_shape_id(row.as_slice()), RowShapeId::MAX, "stamping time must not change the id");
}

#[test]
fn the_flag_bits_never_change_the_shape_id() {
	// a timed row whose id read back with a flag bit in it would resolve to a shape that was never registered
	let mut buf = vec![0u8; SHAPE_HEADER_SIZE + DateTime::ENCODED_SIZE];
	write_shape_id(&mut buf, RowShapeId::MAX);
	write_storage_time(&mut buf, at_nanos(1));
	write_not_before(&mut buf, at_nanos(2));

	assert_eq!(read_shape_id(&buf), RowShapeId::MAX);
	assert_eq!(read_storage_time(&buf), Some(at_nanos(1)));
	assert_eq!(read_not_before(&buf), Some(at_nanos(2)));
}

#[test]
fn the_largest_id_sets_no_flag() {
	// every id bit set must still read as an untimed row, or the top id bit would be mistaken for HAS_NOT_BEFORE
	let mut buf = vec![0u8; SHAPE_HEADER_SIZE + DateTime::ENCODED_SIZE];
	write_shape_id(&mut buf, RowShapeId::MAX);

	assert_eq!(read_storage_time(&buf), None);
	assert_eq!(read_not_before(&buf), None);
	assert_eq!(HAS_TIME & RowShapeId::MAX.0, 0, "HAS_TIME must sit above every id bit");
	assert_eq!(HAS_NOT_BEFORE & RowShapeId::MAX.0, 0, "HAS_NOT_BEFORE must sit above every id bit");
}

#[test]
fn restamping_the_id_keeps_both_flags() {
	// an id write that overwrote the whole word would silently drop #time and not_before
	let mut buf = vec![0u8; SHAPE_HEADER_SIZE + DateTime::ENCODED_SIZE];
	write_shape_id(&mut buf, RowShapeId::MAX);
	write_storage_time(&mut buf, at_nanos(3));
	write_not_before(&mut buf, at_nanos(4));

	write_shape_id(&mut buf, RowShapeId(1));

	assert_eq!(read_shape_id(&buf), RowShapeId(1), "the restamp must clear every old id bit");
	assert_eq!(read_storage_time(&buf), Some(at_nanos(3)));
	assert_eq!(read_not_before(&buf), Some(at_nanos(4)));
}

#[test]
fn the_flags_byte_is_not_the_first_bitvec_byte() {
	let shape = shape(8);
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();

	shape.set::<u64>(&mut row, 0, 1u64);
	assert!(row.is_defined(0));
	assert_eq!(shape.time(row.as_slice()), None, "defining field 0 must not set HAS_TIME");

	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	row.set_time(at_nanos(9));
	for i in 0..8 {
		assert!(!row.is_defined(i), "stamping #time must not define field {i}");
	}
}

#[test]
fn time_consumes_no_definedness_bit() {
	let shape = shape(9);
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	row.set_time(DateTime::MAX);

	for i in 0..9 {
		assert!(!row.is_defined(i), "field {i} must start undefined regardless of #time");
	}

	shape.set::<u64>(&mut row, 3, 42u64);
	assert!(row.is_defined(3), "bit 3 maps to user field 3, not to a system slot");
	for i in (0..9).filter(|i| *i != 3) {
		assert!(!row.is_defined(i), "defining field 3 must not define field {i}");
	}

	assert_eq!(shape.time(row.as_slice()), Some(DateTime::MAX), "#time is unaffected by definedness writes");
	assert_eq!(shape.bitvec_size(), 2, "9 fields still need exactly 2 bitvec bytes");

	let mut expected = vec![1, 0, 0, 0x80];
	expected.extend(LeBytes::to_le_bytes(&DateTime::MAX));
	expected.extend([0b0000_1000, 0]);
	expected.extend([0; 24]);
	expected.extend(42u64.to_le_bytes());
	expected.extend([0; 40]);
	assert_eq!(row.as_slice(), expected);
}

#[test]
fn a_stamp_slot_holds_exactly_one_datetime_encoding() {
	let mut row = RegisteredRowShape::new(shape(1).clone(), RowShapeId(1)).allocate_table();
	let stamp = at_nanos(0x0102_0304_0506_0708);
	row.set_time(stamp);

	assert_eq!(&row.as_slice()[TIME_OFFSET..TIME_OFFSET + DateTime::ENCODED_SIZE], &stamp.to_le_bytes());
	assert_eq!(DateTime::from_le_bytes(stamp.to_le_bytes()), stamp);
}
