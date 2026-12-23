// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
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
