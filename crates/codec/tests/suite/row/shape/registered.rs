// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder, read_shape_id},
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
};
use reifydb_value::value::value_type::ValueType;

const SOURCE_FAMILIES: [RowFamily; 4] = [RowFamily::Table, RowFamily::Series, RowFamily::RingBuffer, RowFamily::Queue];

fn fields() -> Vec<RowShapeField> {
	vec![RowShapeField::of("id", ValueType::Int32)]
}

#[test]
#[should_panic(expected = "a Catalog shape carries no shape id, so it is never registered")]
fn registered_shape_refuses_a_non_source_family() {
	// a catalog row has no header, so a registered id would be written over its first field
	RegisteredRowShape::new(RowShape::new(RowFamily::Catalog, fields()), RowShapeId(1));
}

#[test]
#[should_panic(expected = "so it would spill into the flag bits")]
fn an_id_above_max_is_refused() {
	// an id above the mask would read back as a flagged row with a different id
	RegisteredRowShape::new(RowShape::new(RowFamily::Table, fields()), RowShapeId(RowShapeId::MAX.0 + 1));
}

#[test]
fn every_non_source_family_is_refused() {
	// any family without a shape id slot would have its first header or field bytes overwritten by the id
	for family in [
		RowFamily::Catalog,
		RowFamily::Pod,
		RowFamily::Operator,
		RowFamily::QueueAttempt,
		RowFamily::QueueDeduplication,
	] {
		let refused = std::panic::catch_unwind(|| {
			RegisteredRowShape::new(RowShape::new(family, fields()), RowShapeId(1))
		});
		assert!(refused.is_err(), "{family:?} must not be registrable");
	}
}

fn allocated(shape: &RegisteredRowShape) -> EncodedBytes {
	match shape.family() {
		RowFamily::Table => shape.allocate_table().freeze_bytes(),
		RowFamily::Series => shape.allocate_series().freeze_bytes(),
		RowFamily::RingBuffer => shape.allocate_ringbuffer().freeze_bytes(),
		RowFamily::Queue => shape.allocate_queue().freeze_bytes(),
		other => panic!("{other:?} is not a source family"),
	}
}

#[test]
fn a_source_row_starts_with_its_shape_id() {
	// the reader resolves a stored row's shape from these four bytes alone, so they must be the little-endian id
	let id = RowShapeId(0x0A0B_0C0D);
	for family in SOURCE_FAMILIES {
		let shape = RegisteredRowShape::new(RowShape::new(family, fields()), id);
		let row = allocated(&shape);

		assert_eq!(&row.as_slice()[..4], &[0x0D, 0x0C, 0x0B, 0x0A], "{family:?} must lead with the id");
		assert_eq!(read_shape_id(row.as_slice()), id, "{family:?} must read back the id it was stamped with");
	}
}

#[test]
fn two_ids_over_one_layout_stamp_different_rows() {
	// the id comes from the registration, never from the fields, or an altered table would reuse its old id
	let first = RegisteredRowShape::new(RowShape::new(RowFamily::Table, fields()), RowShapeId(1));
	let second = RegisteredRowShape::new(RowShape::new(RowFamily::Table, fields()), RowShapeId(2));

	assert_eq!(read_shape_id(first.allocate_table().freeze_bytes().as_slice()), RowShapeId(1));
	assert_eq!(read_shape_id(second.allocate_table().freeze_bytes().as_slice()), RowShapeId(2));
}
