// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::derive_key;

fn expand(source: &str) -> String {
	derive_key(source.parse().unwrap()).to_string()
}

#[test]
fn missing_attribute_is_rejected() {
	let out = expand("struct RowKey { row: u64 }");
	assert!(out.contains("compile_error"), "{out}");
	assert!(out.contains("key"), "{out}");
}

#[test]
fn a_well_formed_struct_expands_without_an_error() {
	let out = expand("#[key(tag = Row)] struct RowKey { table: u64, row: RowNumber }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("impl RowKey { pub const TAG"), "{out}");
	assert!(out.contains("KeyTag :: Row"), "{out}");
}

#[test]
fn fields_are_encoded_in_declaration_order() {
	let out = expand("#[key(tag = Row)] struct RowKey { table: u64, row: RowNumber }");
	let table = out.find("self . table").expect("table field encoded");
	let row = out.find("self . row").expect("row field encoded");
	assert!(table < row, "{out}");
}

#[test]
fn a_repr_u8_field_encodes_the_discriminant_and_decodes_through_try_from() {
	let out = expand("#[key(tag = SystemVersion)] struct K { #[key(repr = u8)] version: SystemVersion }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("extend_u8 (self . version as u8)"), "{out}");
	assert!(out.contains("SystemVersion :: try_from"), "{out}");
}

#[test]
fn a_repr_u8_field_still_rejects_a_type_the_attribute_was_not_put_on() {
	let out = expand("#[key(tag = SystemVersion)] struct K { version: SystemVersion }");
	assert!(out.contains("compile_error"), "{out}");
}

#[test]
fn an_unrecognised_field_type_is_rejected() {
	let out = expand("#[key(tag = Row)] struct RowKey { at: String }");
	assert!(out.contains("compile_error"), "{out}");
	assert!(out.contains("at"), "{out}");
	assert!(out.contains("String"), "{out}");
}

#[test]
fn a_tuple_struct_is_rejected() {
	let out = expand("#[key(tag = Row)] struct RowKey(u64);");
	assert!(out.contains("compile_error"), "{out}");
}

#[test]
fn a_generic_struct_is_rejected() {
	let out = expand("#[key(tag = Row)] struct RowKey<T> { row: T }");
	assert!(out.contains("compile_error"), "{out}");
}

#[test]
fn a_byte_array_field_maps_to_blob16() {
	let out = expand("#[key(tag = Row)] struct RowKey { blob: [u8; 16] }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("extend_raw"));
}

#[test]
fn a_byte_array_of_the_wrong_width_is_rejected() {
	let out = expand("#[key(tag = Row)] struct RowKey { blob: [u8; 32] }");
	assert!(out.contains("compile_error"), "{out}");
}

#[test]
fn a_column_id_encodes_via_its_wrapped_u64() {
	let out = expand("#[key(tag = Table)] struct TableKey { table: TableId, column: ColumnId }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("self . column . 0"), "{out}");
	assert!(out.contains("ColumnId (de . read_u64 () . ok () ?)"), "{out}");
}

#[test]
fn a_table_series_or_ringbuffer_id_encodes_with_its_object_type_byte() {
	// Without the type byte a volatile id decodes back as a persistent one and its rows are looked up under the
	// wrong tag.
	for (ty, variant) in [("TableId", "Table"), ("SeriesId", "Series"), ("RingBufferId", "RingBuffer")] {
		let out = expand(&format!("#[key(tag = Table)] struct TableKey {{ id: {ty} }}"));
		assert!(!out.contains("compile_error"), "{out}");
		assert!(out.contains("serializer . extend_object_id (self . id)"), "{out}");
		assert!(out.contains(&format!("ObjectId :: {variant} (id) => id , _ => return None")), "{out}");
		assert!(!out.contains("read_u64"), "{out}");
	}
}

#[test]
fn an_option_u8_field_encodes_as_a_fixed_two_byte_presence_and_value_pair() {
	let out = expand("#[key(tag = Row)] struct RowKey { tag: Option<u8> }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("with_capacity (3)"), "{out}: width must stay fixed at 2 bytes for None and Some");
	assert!(out.contains("Some (v) => { serializer . extend_u8 (1u8) . extend_u8 (v) ; }"), "{out}");
	assert!(out.contains("None => { serializer . extend_u8 (0u8) . extend_u8 (0u8) ; }"), "{out}");
	assert!(out.contains("1u8 => Some (de . read_u8 () . ok () ?)"), "{out}");
	assert!(out.contains("0u8 => { de . read_u8 () . ok () ?; None }"), "{out}");
}

#[test]
fn object_id_and_storage_id_encode_via_the_catalog_ext() {
	let out = expand("#[key(tag = Row)] struct RowKey { storage: StorageId, object: ObjectId }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("extend_object_id (self . storage)"), "{out}");
	assert!(out.contains("extend_object_id (self . object)"), "{out}");
	assert!(out.contains("StorageId :: from_object (de . read_object_id () . ok () ?) ?"), "{out}");
	assert!(out.contains("de . read_object_id () . ok () ?"), "{out}");
}
