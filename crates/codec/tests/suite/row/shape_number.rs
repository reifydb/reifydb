// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	envelope::{Envelope, EnvelopeBuilder},
	shape::{RowFamily, RowShape, RowShapeField, number::OperatorShapeNumber},
};
use reifydb_value::{
	factory::time::at_nanos,
	value::{partition::Partition, value_type::ValueType},
};

const SHAPE_NUMBER_BIT: u8 = 1 << 1;

const TIME_BIT: u8 = 1 << 0;

fn partition() -> Partition {
	Partition::from_encoded(&u128::to_be_bytes(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10))
}

#[test]
fn a_shape_number_round_trips_through_the_envelope() {
	// a number that does not read back sends a join run to another shape's decoder
	let number = OperatorShapeNumber(0x0A0B_0C0D);
	let row = EnvelopeBuilder::new().shape_number(number).build(b"body");
	let envelope = Envelope::try_view(&row).expect("the builder writes a complete header");

	assert_eq!(envelope.flags(), SHAPE_NUMBER_BIT);
	assert_eq!(envelope.header_size(), 1 + 4);
	assert_eq!(envelope.shape_number(), Some(number));
	assert_eq!(envelope.time(), None);
	assert_eq!(envelope.body(), b"body");
}

#[test]
fn a_timed_join_row_pays_thirteen_header_bytes() {
	// an 8 byte slot for the number keeps the 4 bytes per stored row the u32 was meant to save
	let number = OperatorShapeNumber(7);
	let time = at_nanos(33);
	let row = EnvelopeBuilder::new().time(time).shape_number(number).build(b"row");
	let envelope = Envelope::try_view(&row).expect("the builder writes a complete header");

	assert_eq!(envelope.flags(), TIME_BIT | SHAPE_NUMBER_BIT);
	assert_eq!(envelope.header_size(), 1 + 8 + 4);
	assert_eq!(envelope.time(), Some(time));
	assert_eq!(envelope.shape_number(), Some(number));
	assert_eq!(envelope.body(), b"row");
}

#[test]
fn a_shape_number_never_overlaps_the_time_commit_version_or_partition() {
	// a wrong offset reads a neighbour's bytes as the shape number instead of failing
	let number = OperatorShapeNumber(u32::MAX - 1);
	let time = at_nanos(33);
	let row = EnvelopeBuilder::new()
		.time(time)
		.shape_number(number)
		.commit_version(0x1122_3344_5566_7788)
		.partition(partition())
		.build(b"payload");
	let envelope = Envelope::try_view(&row).expect("the builder writes a complete header");

	assert_eq!(envelope.header_size(), 1 + 8 + 4 + 8 + 2 + 16);
	assert_eq!(envelope.shape_number(), Some(number));
	assert_eq!(envelope.time(), Some(time));
	assert_eq!(envelope.commit_version(), Some(0x1122_3344_5566_7788));
	assert_eq!(envelope.partition(), Some(partition()));
	assert_eq!(envelope.body(), b"payload");
}

#[test]
fn a_row_without_a_shape_number_reports_none() {
	// a decoder must see the missing number, never a zero that names shape 0
	let row = EnvelopeBuilder::new().time(at_nanos(1)).build(b"x");
	let envelope = Envelope::try_view(&row).expect("the builder writes a complete header");

	assert_eq!(envelope.shape_number(), None);
}

#[test]
fn from_layout_keeps_the_stored_offsets_and_equals_the_shape_by_value() {
	// recomputing offsets on load would misread every persisted row of a shape
	let built = RowShape::new(
		RowFamily::Table,
		vec![RowShapeField::of("id", ValueType::Int64), RowShapeField::optional_of("name", ValueType::Utf8)],
	);
	let mut fields = built.fields().to_vec();
	fields[1].offset += 64;

	let loaded = RowShape::from_layout(RowFamily::Table, fields.clone());

	assert_eq!(loaded.fields(), fields.as_slice());
	assert_eq!(loaded.family(), RowFamily::Table);
	assert_eq!(RowShape::from_layout(RowFamily::Table, built.fields().to_vec()), built);
}

#[test]
fn two_families_over_the_same_fields_are_not_equal_by_value() {
	// with no fingerprint, equality is the only guard that keeps a series layout apart from a table one
	let fields = vec![RowShapeField::of("id", ValueType::Int64)];
	let table = RowShape::new(RowFamily::Table, fields.clone());
	let series = RowShape::new(RowFamily::Series, fields);

	assert_ne!(
		RowShape::from_layout(RowFamily::Table, table.fields().to_vec()),
		RowShape::from_layout(RowFamily::Series, series.fields().to_vec())
	);
}

#[test]
fn a_clone_and_a_separately_built_equal_shape_both_compare_equal() {
	// a pointer-only fast path would split one layout into two cache entries
	let fields = vec![RowShapeField::of("id", ValueType::Int64), RowShapeField::optional_of("n", ValueType::Utf8)];
	let shape = RowShape::new(RowFamily::Table, fields.clone());

	assert_eq!(shape, shape.clone());
	assert_eq!(shape, RowShape::new(RowFamily::Table, fields));
}

#[test]
fn shapes_differing_only_in_optionality_are_not_equal() {
	// the defined bits differ, so equal shapes here would misread none cells
	let bare = RowShape::new(RowFamily::Table, vec![RowShapeField::of("id", ValueType::Int64)]);
	let optional = RowShape::new(RowFamily::Table, vec![RowShapeField::optional_of("id", ValueType::Int64)]);

	assert_ne!(bare, optional);
}
