// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::panic::{AssertUnwindSafe, catch_unwind};

use reifydb_codec::row::{
	pod::EncodedPodRow,
	shape::{RowFamily, RowShape, RowShapeField},
};
use reifydb_value::value::{
	constraint::TypeConstraint,
	dictionary::{DictionaryEntryId, DictionaryId},
	value_type::{ValueType, type_spec::TypeSpec},
};

fn dictionary_shape(id_type: ValueType) -> RowShape {
	let constraint =
		TypeConstraint::dictionary(DictionaryId::from(42u64), id_type, TypeSpec::bare(ValueType::Utf8));
	RowShape::new(RowFamily::Pod, vec![RowShapeField::new("status", constraint)])
}

fn one_id_per_width() -> [(DictionaryEntryId, usize); 5] {
	[
		(DictionaryEntryId::U8(7), 1),
		(DictionaryEntryId::U16(7), 2),
		(DictionaryEntryId::U32(7), 4),
		(DictionaryEntryId::U64(7), 8),
		(DictionaryEntryId::U128(7), 16),
	]
}

#[test]
fn a_dictionary_id_of_every_width_reads_back_what_was_written() {
	// Without each arm writing and reading the same width, an id comes back as a neighbouring byte pattern.
	let entries = [
		DictionaryEntryId::U8(u8::MAX),
		DictionaryEntryId::U16(u16::MAX),
		DictionaryEntryId::U32(u32::MAX),
		DictionaryEntryId::U64(u64::MAX),
		DictionaryEntryId::U128(u128::MAX),
	];
	for entry in entries {
		let shape = dictionary_shape(entry.id_type());
		let mut row = shape.allocate_pod();
		shape.set_dictionary_id(&mut row, 0, &entry);

		assert_eq!(shape.get_dictionary_id(&row, 0), entry);
	}
}

#[test]
fn a_dictionary_id_is_stored_little_endian_at_its_field_offset() {
	// Without a fixed byte order, rows written by one build are misread by another.
	let shape = dictionary_shape(ValueType::Uint32);
	let mut row = shape.allocate_pod();
	shape.set_dictionary_id(&mut row, 0, &DictionaryEntryId::U32(0x0403_0201));
	let offset = shape.fields()[0].offset as usize;

	assert_eq!(&row[offset..offset + 4], &[1, 2, 3, 4]);
}

#[test]
fn a_dictionary_id_read_from_a_row_cut_short_of_its_slot_panics() {
	// Without a bounds check on the slot, a row truncated on disk is read past the end of its buffer.
	let mut read_past_the_end = Vec::new();
	for (entry, width) in one_id_per_width() {
		let shape = dictionary_shape(entry.id_type());
		let mut row = shape.allocate_pod();
		shape.set_dictionary_id(&mut row, 0, &entry);
		let slot_end = shape.fields()[0].offset as usize + width;
		assert_eq!(shape.get_dictionary_id(&row, 0), entry);
		let truncated = row[..slot_end - 1].to_vec();

		if catch_unwind(AssertUnwindSafe(|| shape.get_dictionary_id(&truncated, 0))).is_ok() {
			read_past_the_end.push(entry.id_type());
		}
	}

	assert_eq!(read_past_the_end, Vec::<ValueType>::new());
}

#[test]
fn a_dictionary_id_written_to_a_row_cut_short_of_its_slot_panics() {
	// Without a bounds check on the slot, the write lands in memory the row does not own.
	let mut written_past_the_end = Vec::new();
	for (entry, width) in one_id_per_width() {
		let shape = dictionary_shape(entry.id_type());
		let slot_end = shape.fields()[0].offset as usize + width;
		let mut truncated = EncodedPodRow::new(&shape.allocate_pod()[..slot_end - 1]).thaw();

		if catch_unwind(AssertUnwindSafe(|| shape.set_dictionary_id(&mut truncated, 0, &entry))).is_ok() {
			written_past_the_end.push(entry.id_type());
		}
	}

	assert_eq!(written_past_the_end, Vec::<ValueType>::new());
}
