// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	encoding::LeBytes,
	factory::time::at_nanos,
	value::{datetime::DateTime, value_type::ValueType},
};

use crate::row::{
	bytes::{
		CREATED_AT_OFFSET, FINGERPRINT_SIZE, FLAGS_OFFSET, HAS_TIME, RowBuilder, SHAPE_HEADER_SIZE,
		TIME_OFFSET, UPDATED_AT_OFFSET,
	},
	shape::{RowFamily, RowShape, RowShapeField},
};

fn shape(field_count: usize) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		(0..field_count).map(|i| RowShapeField::unconstrained(format!("f{i}"), ValueType::Uint64)).collect(),
	)
}

#[test]
fn time_round_trips_independently_of_created_at_and_updated_at() {
	let shape = shape(1);
	let mut row = shape.allocate_table();

	row.set_timestamps(at_nanos(11), at_nanos(22));
	row.set_time(at_nanos(33));

	assert_eq!(shape.created_at(&row), at_nanos(11));
	assert_eq!(shape.updated_at(&row), at_nanos(22));
	assert_eq!(shape.time(&row), Some(at_nanos(33)));

	row.set_time(at_nanos(44));
	assert_eq!(shape.created_at(&row), at_nanos(11), "writing #time must not disturb created_at");
	assert_eq!(shape.updated_at(&row), at_nanos(22), "writing #time must not disturb updated_at");
	assert_eq!(shape.time(&row), Some(at_nanos(44)));

	row.set_timestamps(at_nanos(55), at_nanos(66));
	assert_eq!(shape.time(&row), Some(at_nanos(44)), "writing the wall stamps must not disturb #time");
}

#[test]
fn time_survives_a_verbatim_rewrite_that_refreshes_updated_at() {
	let mut row = shape(1).allocate_table();
	row.set_timestamps(at_nanos(7), at_nanos(7));
	row.set_time(at_nanos(1_000));

	let created_at = row.created_at();
	row.set_timestamps(created_at, at_nanos(99));

	assert_eq!(row.created_at(), at_nanos(7));
	assert_eq!(row.updated_at(), at_nanos(99), "the rewrite refreshes updated_at");
	assert_eq!(row.time(), Some(at_nanos(1_000)), "#time is propagated, never re-stamped locally");
}

#[test]
fn the_header_slots_end_before_the_bitvec_begins() {
	assert_eq!(CREATED_AT_OFFSET, FINGERPRINT_SIZE, "the first stamp starts where the fingerprint ends");
	assert_eq!(UPDATED_AT_OFFSET, CREATED_AT_OFFSET + DateTime::ENCODED_SIZE);
	assert_eq!(TIME_OFFSET, UPDATED_AT_OFFSET + DateTime::ENCODED_SIZE);
	assert_eq!(
		FLAGS_OFFSET,
		TIME_OFFSET + DateTime::ENCODED_SIZE,
		"the flags byte sits after the last stamp, whatever a DateTime is worth"
	);
	assert_eq!(SHAPE_HEADER_SIZE, FLAGS_OFFSET + 1, "the bitvec must start after the flags byte");

	let shape = shape(9);
	let mut row = shape.allocate_table();

	for i in 0..9 {
		shape.set::<u64>(&mut row, i, (i as u64 + 1) * 1_000);
	}
	row.set_timestamps(at_nanos(1), at_nanos(2));
	row.set_time(DateTime::MAX);

	for i in 0..9 {
		assert_eq!(shape.get::<u64>(&row, i), (i as u64 + 1) * 1_000, "field {i} misread");
		assert!(row.is_defined(i), "field {i} lost its definedness bit to a header write");
	}
	assert_eq!(row.created_at(), at_nanos(1));
	assert_eq!(row.updated_at(), at_nanos(2));
	assert_eq!(row.time(), Some(DateTime::MAX));
}

#[test]
fn a_row_that_was_never_stamped_carries_no_time() {
	let shape = shape(3);
	let mut row = shape.allocate_table();

	assert_eq!(shape.time(&row), None, "a freshly allocated row carries no #time");

	shape.set::<u64>(&mut row, 0, 7u64);
	row.set_timestamps(at_nanos(1), at_nanos(2));

	assert_eq!(shape.time(&row), None, "writing fields and wall stamps must not conjure a #time");
	assert_eq!(shape.time(row.clone().freeze().as_slice()), None, "absence must survive the freeze");
}

#[test]
fn an_epoch_stamp_is_a_real_time_not_an_absence() {
	let mut row = shape(1).allocate_table();
	row.set_time(DateTime::EPOCH);

	assert_eq!(row.time(), Some(DateTime::EPOCH));
	assert_ne!(row.time(), None, "an explicitly stamped epoch is present, not absent");
}

#[test]
fn stamping_time_leaves_every_other_flag_bit_clear() {
	let shape = shape(4);
	let mut row = shape.allocate_table();

	assert_eq!(row.as_slice()[FLAGS_OFFSET], 0, "allocation must leave the flags byte clear");

	row.set_time(at_nanos(5));
	assert_eq!(row.as_slice()[FLAGS_OFFSET], HAS_TIME, "set_time must touch only its own bit");

	row.set_timestamps(at_nanos(1), at_nanos(2));
	row.set_fingerprint(shape.fingerprint());
	shape.set::<u64>(&mut row, 3, 42u64);
	assert_eq!(row.as_slice()[FLAGS_OFFSET], HAS_TIME, "no other header or field write may reach the flags byte");
}

#[test]
fn the_flags_byte_is_not_the_first_bitvec_byte() {
	let shape = shape(8);
	let mut row = shape.allocate_table();

	shape.set::<u64>(&mut row, 0, 1u64);
	assert!(row.is_defined(0));
	assert_eq!(row.time(), None, "defining field 0 must not set HAS_TIME");

	let mut row = shape.allocate_table();
	row.set_time(at_nanos(9));
	for i in 0..8 {
		assert!(!row.is_defined(i), "stamping #time must not define field {i}");
	}
}

#[test]
fn time_consumes_no_definedness_bit() {
	let shape = shape(9);
	let mut row = shape.allocate_table();
	row.set_time(DateTime::MAX);

	for i in 0..9 {
		assert!(!row.is_defined(i), "field {i} must start undefined regardless of #time");
	}

	shape.set::<u64>(&mut row, 3, 42u64);
	assert!(row.is_defined(3), "bit 3 maps to user field 3, not to a system slot");
	for i in (0..9).filter(|i| *i != 3) {
		assert!(!row.is_defined(i), "defining field 3 must not define field {i}");
	}

	assert_eq!(row.time(), Some(DateTime::MAX), "#time is unaffected by definedness writes");
	assert_eq!(shape.bitvec_size(), 2, "9 fields still need exactly 2 bitvec bytes");
	assert_eq!(shape.data_offset(), SHAPE_HEADER_SIZE + 2);
}

#[test]
fn a_stamp_slot_holds_exactly_one_datetime_encoding() {
	let mut row = shape(1).allocate_table();
	let stamp = at_nanos(0x0102_0304_0506_0708);
	row.set_time(stamp);

	assert_eq!(&row.as_slice()[TIME_OFFSET..TIME_OFFSET + DateTime::ENCODED_SIZE], &stamp.to_le_bytes());
	assert_eq!(DateTime::from_le_bytes(stamp.to_le_bytes()), stamp);
}
