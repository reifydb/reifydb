// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::derive_typed_key;

fn expand(source: &str) -> String {
	derive_typed_key(source.parse().unwrap()).to_string()
}

#[test]
fn a_bare_field_is_rejected() {
	let out = expand("struct JoinLeftKey { group: GroupId, row: Asc<RowNumber> }");
	assert!(out.contains("compile_error"), "{out}");
	assert!(out.contains("group"), "{out}");
	assert!(out.contains("declare a direction"), "{out}");
}

#[test]
fn a_bare_field_in_trailing_place_is_rejected() {
	let out = expand("struct JoinLeftKey { group: Desc<GroupId>, row: RowNumber }");
	assert!(out.contains("compile_error"), "{out}");
	assert!(out.contains("row"), "{out}");
}

#[test]
fn a_well_formed_struct_expands_without_an_error() {
	let out = expand("struct JoinLeftKey { group: Desc<GroupId>, row: Asc<RowNumber> }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("impl Ord for JoinLeftKey"), "{out}");
	assert!(out.contains("impl KeyLayout for JoinLeftKey"), "{out}");
}

#[test]
fn columns_keep_the_declared_direction_in_field_order() {
	let out = expand("struct JoinLeftKey { group: Desc<GroupId>, row: Asc<RowNumber> }");
	let desc = out.find("Direction :: Desc").expect("group must be descending");
	let asc = out.find("Direction :: Asc").expect("row must be ascending");
	assert!(desc < asc, "{out}");
	assert!(out.contains("KeyColumnType :: Blob24"), "{out}");
	assert!(out.contains("KeyColumnType :: U64"), "{out}");
}

#[test]
fn column_names_are_the_field_names() {
	let out = expand("struct JoinLeftKey { group: Desc<GroupId>, row: Asc<RowNumber> }");
	let group = out.find("\"group\"").expect("group column");
	let row = out.find("\"row\"").expect("row column");
	assert!(group < row, "{out}");
}

#[test]
fn every_field_carries_a_sealed_direction_bound() {
	let out = expand("struct JoinLeftKey { group: Desc<GroupId>, row: Asc<RowNumber> }");
	assert!(out.contains("KeyField"), "{out}");
}

#[test]
fn an_unrecognised_inner_type_is_rejected() {
	let out = expand("struct WeirdKey { at: Asc<Instant> }");
	assert!(out.contains("compile_error"), "{out}");
	assert!(out.contains("at"), "{out}");
	assert!(out.contains("Instant"), "{out}");
}

#[test]
fn a_path_qualified_wrapper_is_accepted() {
	let out = expand("struct JoinLeftKey { group: direction::Desc<GroupId> }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("Direction :: Desc"), "{out}");
}

#[test]
fn a_row_number_field_maps_to_the_u64_column() {
	let out = expand("struct JoinLeftKey { row: Asc<RowNumber> }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("KeyColumnType :: U64"), "{out}");
}

#[test]
fn a_byte_array_field_maps_to_the_blob_column() {
	let out = expand("struct CustomKey { blob: Asc<[u8; 16]> }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("KeyColumnType :: Blob16"), "{out}");
}

#[test]
fn every_blob_width_the_catalogue_admits_has_a_byte_array_spelling() {
	for (width, column) in [(16usize, "Blob16"), (24, "Blob24")] {
		let out = expand(&format!("struct ProbeKey {{ blob: Asc<[u8; {width}]> }}"));
		assert!(!out.contains("compile_error"), "{width}: {out}");
		assert!(out.contains(&format!("KeyColumnType :: {column}")), "{width}: {out}");
	}
}

#[test]
fn a_byte_array_of_an_unmapped_width_is_rejected() {
	let out = expand("struct ProbeKey { blob: Asc<[u8; 20]> }");
	assert!(out.contains("compile_error"), "{out}");
}

#[test]
fn every_catalogue_field_type_maps_to_its_declared_width() {
	for (inner, column) in [
		("u8", "U8"),
		("TimerKind", "U8"),
		("u64", "U64"),
		("RowNumber", "U64"),
		("DateTime", "U64"),
		("RowShapeFingerprint", "U64"),
		("ContentVersion", "U64"),
		("GroupId", "Blob24"),
		("Hash128", "Blob16"),
		("Partition", "Blob16"),
	] {
		let out = expand(&format!("struct ProbeKey {{ field: Asc<{inner}> }}"));
		assert!(!out.contains("compile_error"), "{inner}: {out}");
		assert!(out.contains(&format!("KeyColumnType :: {column}")), "{inner}: {out}");
	}
}

#[test]
fn a_type_outside_the_closed_set_is_rejected_by_name() {
	let out = expand("struct ProbeKey { field: Asc<Duration> }");
	assert!(out.contains("compile_error"), "{out}");
	assert!(out.contains("Duration"), "{out}");
	assert!(out.contains("no key column type"), "{out}");
}

#[test]
fn a_variable_width_field_is_rejected() {
	for source in [
		"struct CustomKey { blob: Asc<Bytes> }",
		"struct CustomKey { blob: Asc<Vec<u8>> }",
		"struct CustomKey { blob: Asc<EncodedKey> }",
	] {
		let out = expand(source);
		assert!(out.contains("compile_error"), "{out}");
		assert!(out.contains("blob"), "{out}");
	}
}

#[test]
fn a_byte_array_of_the_wrong_width_is_rejected() {
	let out = expand("struct CustomKey { blob: Asc<[u8; 32]> }");
	assert!(out.contains("compile_error"), "{out}");
}

#[test]
fn a_key_impl_is_emitted_with_the_carry_chain() {
	let out = expand("struct JoinLeftKey { group: Desc<GroupId>, row: Asc<RowNumber> }");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("impl BoundedKey for JoinLeftKey"), "{out}");
	let row_first = out.find("DenseKey :: successor (& self . row)").expect("row is tried first");
	let group_second = out.find("DenseKey :: successor (& self . group)").expect("group carries");
	assert!(row_first < group_second, "{out}");
}

#[test]
fn a_singleton_key_expands_to_an_empty_column_list() {
	let out = expand("struct NodeCounterKey {}");
	assert!(!out.contains("compile_error"), "{out}");
	assert!(out.contains("impl KeyLayout for NodeCounterKey"), "{out}");
}

#[test]
fn a_tuple_struct_is_rejected() {
	let out = expand("struct JoinLeftKey(Desc<GroupId>);");
	assert!(out.contains("compile_error"), "{out}");
}

#[test]
fn a_generic_struct_is_rejected() {
	let out = expand("struct JoinLeftKey<T> { group: Desc<T> }");
	assert!(out.contains("compile_error"), "{out}");
}
