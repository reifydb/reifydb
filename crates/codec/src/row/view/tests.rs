// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc, thread};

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

const OVERLAY_HEADER: usize = 16;

fn base(text: &str, row_number: u64) -> RowBase {
	let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int32, ValueType::Utf8]);
	let mut builder = shape.allocate_table();
	shape.set_values(&mut builder, &[Value::Int32(7), Value::Utf8(text.to_string())])
		.expect("test row value must encode");
	RowBase::new(builder.freeze_bytes(), shape, RowNumber(row_number))
}

#[test]
fn charge_size_counts_the_row_struct_every_base_byte_and_the_overlay_heap() {
	// A charge that skips the row struct, a base, the overlay text, or a spilled overlay lets a query grow past its
	// memory limit.
	// The overlay block carries a 16-byte len/cap header before its values; a second base spills the bases to the
	// heap.
	let first = base("short", 1);
	let second = base("a much longer stored text", 2);
	let single = Row::new(smallvec![first.clone()], SmallVec::new());
	assert_eq!(
		single.charge_size(),
		size_of::<Row>() + first.bytes.len(),
		"a one-base row with no overlay is charged its struct and stored bytes exactly"
	);

	let bare = Row::new(smallvec![first.clone(), second.clone()], SmallVec::new());
	assert!(bare.bases.spilled(), "a second base spills past the single inline base");
	let stored = size_of::<Row>()
		+ bare.bases.capacity() * size_of::<RowBase>()
		+ first.bytes.len()
		+ second.bytes.len();
	assert_eq!(bare.charge_size(), stored, "spilled bases are charged their heap allocation");

	let text = "overlay text of 23 byte";
	let one = Row::new(smallvec![first.clone(), second.clone()], smallvec![Value::Utf8(text.to_string())]);
	assert_eq!(
		one.charge_size(),
		stored + OVERLAY_HEADER + size_of::<Value>() + text.len(),
		"a one-value overlay is charged its exact block and its heap text"
	);
	assert_eq!(
		one.charge_size(),
		one.overlay_size() + first.bytes.len() + second.bytes.len(),
		"the charge is the lift overlay size plus the base bytes, one rule for both"
	);

	let values: Vec<Value> = (0..5).map(Value::Int32).collect();
	let spilled = Row::new(smallvec![first, second], values.into_iter().collect());
	assert!(spilled.overlay.capacity() >= 5, "five overlay values live in the heap block");
	assert_eq!(
		spilled.charge_size(),
		stored + OVERLAY_HEADER + spilled.overlay.capacity() * size_of::<Value>(),
		"an overlay is charged its whole heap block, header included"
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
	shape.set_values(&mut builder, &[Value::Int32(7)]).expect("test row value must encode");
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

fn texts(range: Range<usize>) -> Vec<Value> {
	range.map(|i| Value::Utf8(format!("overlay value {i} on the heap"))).collect()
}

#[test]
fn push_overlay_past_capacity_keeps_every_value_after_the_block_moves() {
	// A realloc that drops, duplicates or loses a value corrupts every overlay read after growth.
	let mut row = Row::new(smallvec![base("a", 1)], SmallVec::new());
	for value in texts(0..40) {
		row.push_overlay(value);
	}
	assert_eq!(row.overlay(), texts(0..40).as_slice());
	assert!(row.overlay.capacity() >= 40);
}

#[test]
fn reserve_then_extend_overlay_appends_after_existing_values() {
	// Writing past the reserved capacity or over the existing values corrupts the overlay block.
	let mut row = Row::new(smallvec![base("a", 1)], texts(0..3).into_iter().collect());
	row.reserve_overlay(5);
	assert!(row.overlay.capacity() >= 8);
	row.extend_overlay(texts(3..8));
	row.extend_overlay(texts(8..20).into_iter().filter(|_| true));
	assert_eq!(row.overlay(), texts(0..20).as_slice());
}

#[test]
fn truncate_overlay_drops_the_tail_once_and_keeps_the_head() {
	// A tail dropped twice frees heap text twice; a tail not dropped leaks it.
	let mut row = Row::new(smallvec![base("a", 1)], texts(0..10).into_iter().collect());
	row.truncate_overlay(12);
	assert_eq!(row.overlay().len(), 10, "truncating past the length keeps every value");
	row.truncate_overlay(4);
	assert_eq!(row.overlay(), texts(0..4).as_slice());
	row.push_overlay(Value::Utf8("after truncate".into()));
	assert_eq!(row.overlay()[4], Value::Utf8("after truncate".into()));
	row.truncate_overlay(0);
	assert!(row.overlay().is_empty());
	row.extend_overlay(texts(0..2));
	assert_eq!(row.overlay(), texts(0..2).as_slice());
}

#[test]
fn cloned_row_owns_its_own_overlay_block() {
	// A shallow clone shares the block, so a write through one row shows in the other and both free it.
	let original = Row::new(smallvec![base("a", 1), base("b", 2)], texts(0..5).into_iter().collect());
	let mut copy = original.clone();
	copy.truncate_overlay(2);
	copy.push_overlay(Value::Int32(9));
	assert_eq!(original.overlay(), texts(0..5).as_slice());
	assert_eq!(copy.overlay(), [texts(0..2), vec![Value::Int32(9)]].concat().as_slice());
	drop(original);
	assert_eq!(copy.overlay().len(), 3);
}

#[test]
fn row_with_an_overlay_moves_to_another_thread_and_drops_there() {
	// The overlay block is owned by raw pointer, so a wrong Send impl frees it on the wrong side or twice.
	let row = Row::new(smallvec![base("a", 1)], texts(0..6).into_iter().collect());
	let shared = Arc::new(row.clone());
	let reader = {
		let shared = shared.clone();
		thread::spawn(move || shared.overlay().to_vec())
	};
	let moved = thread::spawn(move || {
		let mut row = row;
		row.push_overlay(Value::Int32(1));
		row.overlay().len()
	});
	assert_eq!(reader.join().unwrap(), texts(0..6));
	assert_eq!(moved.join().unwrap(), 7);
	assert_eq!(shared.overlay(), texts(0..6).as_slice());
}
