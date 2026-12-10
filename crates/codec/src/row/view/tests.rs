// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	factory::time::at_nanos,
	value::{Value, row_number::RowNumber, value_type::ValueType},
};
use smallvec::{SmallVec, smallvec};

use crate::row::{
	bytes::RowBuilder,
	shape::{RowFamily, RowShape},
	view::{Row, RowBase, RowHeader, RowOverlayIndex, RowSlot},
};

fn base(text: &str, row_number: u64) -> RowBase {
	let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int32, ValueType::Utf8]);
	let mut builder = shape.allocate_table();
	shape.set_values(&mut builder, &[Value::Int32(7), Value::Utf8(text.to_string())]);
	RowBase::new(builder.freeze_bytes(), shape, RowNumber(row_number))
}

#[test]
fn charge_size_counts_the_row_struct_every_base_byte_and_the_overlay_heap() {
	// A charge that skips the row struct, a base, the overlay text, or a spilled overlay lets a query grow past its
	// memory limit.
	let first = base("short", 1);
	let second = base("a much longer stored text", 2);
	let stored = size_of::<Row>() + first.bytes.len() + second.bytes.len();
	let bare = Row::new(smallvec![first.clone(), second.clone()], SmallVec::new());
	assert_eq!(bare.charge_size(), stored, "a row with no overlay is charged its struct and stored bytes exactly");

	let text = "overlay text of 23 byte";
	let inline = Row::new(smallvec![first.clone(), second.clone()], smallvec![Value::Utf8(text.to_string())]);
	assert_eq!(inline.charge_size(), stored + text.len(), "an inline overlay adds only its heap text");
	assert_eq!(
		inline.charge_size(),
		inline.overlay_size() + first.bytes.len() + second.bytes.len(),
		"the charge is the lift overlay size plus the base bytes, one rule for both"
	);

	let values: Vec<Value> = (0..5).map(Value::Int32).collect();
	let spilled = Row::new(smallvec![first, second], values.into_iter().collect());
	assert!(spilled.overlay.spilled(), "five overlay values spill past the inline capacity");
	assert_eq!(
		spilled.charge_size(),
		stored + spilled.overlay.capacity() * size_of::<Value>(),
		"a spilled overlay is charged its heap allocation"
	);
}

#[test]
fn into_parts_returns_the_bases_and_overlay_it_was_built_from() {
	// Losing or reordering a base or overlay value when a node takes a row apart corrupts every slot read after it.
	let row = Row::new(smallvec![base("a", 3), base("b", 4)], smallvec![Value::Int32(1), Value::Utf8("x".into())]);
	assert_eq!(row.bases().len(), 2);
	assert_eq!(row.overlay().len(), 2);
	let (bases, overlay) = row.into_parts();
	let rebuilt = Row::new(bases, overlay);
	assert_eq!(rebuilt.row_number(0), RowNumber(3));
	assert_eq!(rebuilt.row_number(1), RowNumber(4));
	assert_eq!(
		rebuilt.utf8(RowSlot::Base {
			base: 1,
			index: 1
		}),
		Some("b")
	);
	assert_eq!(rebuilt.i32(overlay_slot(0)), Some(1));
	assert_eq!(rebuilt.utf8(overlay_slot(1)), Some("x"));
}

fn header_row(time: bool) -> Row {
	let shape = RowShape::testing(RowFamily::RingBuffer, &[ValueType::Int32]);
	let mut builder = shape.allocate_ringbuffer();
	shape.set_values(&mut builder, &[Value::Int32(7)]);
	builder.set_timestamps(at_nanos(11), at_nanos(22));
	if time {
		builder.set_time(at_nanos(33));
	}
	builder.set_sequence(44);
	Row::new(smallvec![RowBase::new(builder.freeze_bytes(), shape, RowNumber(1))], SmallVec::new())
}

fn header(value: RowHeader) -> RowSlot {
	RowSlot::Header {
		base: 0,
		value,
	}
}

#[test]
fn header_slot_reads_created_at_from_the_row_header() {
	// Reading created_at from the wrong header field, or from a stamp, gives every scan a wrong #created_at.
	let row = header_row(true);
	assert_eq!(row.datetime(header(RowHeader::CreatedAt)), Some(at_nanos(11)));
	assert_eq!(row.value(header(RowHeader::CreatedAt)), Value::DateTime(at_nanos(11)));
}

#[test]
fn header_slot_reads_updated_at_from_the_row_header() {
	// Swapping created_at and updated_at in the header read shows the creation time as the last update.
	let row = header_row(true);
	assert_eq!(row.datetime(header(RowHeader::UpdatedAt)), Some(at_nanos(22)));
	assert_eq!(row.value(header(RowHeader::UpdatedAt)), Value::DateTime(at_nanos(22)));
}

#[test]
fn header_slot_reads_time_and_none_when_the_row_carries_no_time() {
	// A row without a #time stamp must read as a typed none, never as a zero time or a defined value.
	let stamped = header_row(true);
	assert_eq!(stamped.datetime(header(RowHeader::Time)), Some(at_nanos(33)));
	assert!(stamped.is_defined(header(RowHeader::Time)));
	let unstamped = header_row(false);
	assert_eq!(unstamped.datetime(header(RowHeader::Time)), None);
	assert!(!unstamped.is_defined(header(RowHeader::Time)));
	assert_eq!(unstamped.value(header(RowHeader::Time)), Value::none_of(ValueType::DateTime));
}

#[test]
fn header_slot_reads_the_ring_buffer_sequence() {
	// Reading the row number or a stamp instead of the stored sequence breaks ring buffer #sequence.
	let row = header_row(true);
	assert_eq!(row.u64(header(RowHeader::Sequence)), Some(44));
	assert_eq!(row.value(header(RowHeader::Sequence)), Value::Uint64(44));
}

#[test]
fn header_slot_of_a_family_without_the_value_reads_none() {
	// Without the family guard a header read of a field the family does not carry reads garbage bytes.
	let row = Row::new(smallvec![base("a", 1)], SmallVec::new());
	assert_eq!(row.u64(header(RowHeader::Sequence)), None);
	assert!(!row.is_defined(header(RowHeader::Sequence)));
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}
