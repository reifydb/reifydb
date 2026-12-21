// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{CATALOG_HEADER_SIZE, EncodedBytes, RowBuilder},
	catalog::EncodedCatalogRow,
	shape::{RowFamily, RowShape, RowShapeField},
};
use reifydb_value::value::value_type::ValueType;

fn shape() -> RowShape {
	RowShape::new(
		RowFamily::Catalog,
		vec![RowShapeField::of("id", ValueType::Uint64), RowShapeField::of("name", ValueType::Utf8)],
	)
}

fn row(id: u64, name: &str) -> EncodedBytes {
	let shape = shape();
	let mut builder = shape.allocate_catalog();
	shape.set::<u64>(&mut builder, 0, id);
	shape.set_utf8(&mut builder, 1, name);
	builder.freeze_bytes()
}

#[test]
fn definedness_is_read_at_the_catalog_header_not_the_source_header() {
	// Probing byte 13 on a catalog row answers from field data, never from a validity bit.
	let shape = shape();
	let mut builder = shape.allocate_catalog();
	shape.set::<u64>(&mut builder, 0, 7);
	shape.set_none(&mut builder, 1);
	let bytes = builder.freeze_bytes();

	let view = EncodedCatalogRow::view(&bytes);

	assert!(view.is_defined(0), "field 0 was written and must read back defined");
	assert!(!view.is_defined(1), "field 1 was set none and must read back undefined");
	assert_eq!(view.is_defined(0), shape.is_defined(&bytes, 0));
	assert_eq!(view.is_defined(1), shape.is_defined(&bytes, 1));
}

#[test]
fn the_body_is_the_whole_row() {
	// A body starting one byte off shifts every field, so the bitvec reads as a value and the last field overruns.
	let bytes = row(7, "catalog");
	let view = EncodedCatalogRow::view(&bytes);

	assert_eq!(CATALOG_HEADER_SIZE, 0);
	assert_eq!(view.body(), bytes.as_slice());
	assert_eq!(view.len(), bytes.len(), "len is the whole row, not the body");
}

#[test]
fn conversion_to_bytes_and_back_preserves_every_byte() {
	// EncodedBytes crosses the storage boundary, so a conversion that reorders or pads corrupts every catalog row.
	let original = row(7, "catalog");

	let converted: EncodedBytes = EncodedCatalogRow::from(original.clone()).into();

	assert_eq!(converted.as_slice(), original.as_slice());
}

#[test]
fn thawing_a_frozen_row_is_the_only_way_to_rewrite_its_variable_length_field() {
	// body_mut hands out a fixed-length window, so without a thaw a stored catalog name can never be replaced.
	let shape = shape();
	let mut builder = shape.allocate_catalog();
	shape.set::<u64>(&mut builder, 0, 7);
	shape.set_utf8(&mut builder, 1, "short");
	let frozen = builder.freeze();
	let length_before = frozen.len();

	let mut thawed = frozen.thaw();
	shape.set::<u64>(&mut thawed, 0, 8);
	shape.set_utf8(&mut thawed, 1, "a considerably longer catalog name");
	let refrozen = thawed.freeze();

	assert_eq!(shape.get::<u64>(refrozen.as_slice(), 0), 8);
	assert_eq!(shape.get_utf8(refrozen.as_slice(), 1), "a considerably longer catalog name");
	assert!(refrozen.len() > length_before, "the row must have grown to hold the longer name");
	assert!(refrozen.is_defined(0) && refrozen.is_defined(1), "a resize must not shift the bitvec");
}

#[test]
#[should_panic(expected = "allocate_catalog on a shape of another family")]
fn a_shape_of_another_family_cannot_allocate_a_catalog_row() {
	// A table shape starts its bitvec at 13, so a catalog reader would probe byte 0 and read the shape id as bits.
	RowShape::new(RowFamily::Table, vec![RowShapeField::of("id", ValueType::Uint64)]).allocate_catalog();
}
