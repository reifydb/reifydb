// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{constraint::TypeConstraint, dictionary::DictionaryId, value_type::ValueType};

use super::*;
use crate::interface::catalog::{
	column::{Column, ColumnIndex},
	id::column::ColumnId,
};

#[test]
fn a_stored_list_round_trips_names_and_modes() {
	// the mode must survive the catalog, otherwise a restart keys a value column by its id.
	let declared = vec![PartitionColumn::value("mint"), PartitionColumn::stored("day")];

	let stored = encode_partition_by(&declared);

	assert_eq!(stored, "mint:value,day");
	assert_eq!(decode_partition_by(&stored).unwrap(), declared);
}

#[test]
fn an_unmarked_list_keeps_the_plain_comma_form() {
	// unmarked columns must stay keyed by what the row stores, otherwise every existing partition moves.
	let declared = vec![PartitionColumn::stored("region"), PartitionColumn::stored("id")];

	assert_eq!(encode_partition_by(&declared), "region,id");
	assert_eq!(decode_partition_by("region,id").unwrap(), declared);
}

#[test]
fn an_empty_stored_list_is_no_partition() {
	// an empty text must never decode to one unnamed column, otherwise an unpartitioned object looks partitioned.
	assert_eq!(decode_partition_by("").unwrap(), Vec::new());
	assert_eq!(encode_partition_by(&[]), "");
}

#[test]
fn an_unknown_stored_mode_is_an_error() {
	// an unknown mode must never fall back to stored, otherwise readers and writers key the column differently.
	let err = decode_partition_by("mint:decoded").unwrap_err();

	assert!(err.to_string().contains("unknown mode decoded"), "{err}");
}

fn column(index: u8, name: &str, dictionary_id: Option<DictionaryId>) -> Column {
	Column {
		id: ColumnId(index as u64),
		name: name.to_string(),
		constraint: TypeConstraint::of(ValueType::Utf8),
		properties: vec![],
		index: ColumnIndex(index),
		auto_increment: false,
		dictionary_id,
	}
}

#[test]
fn the_declared_form_is_what_the_parser_reads() {
	// a dictionary column must render its form, otherwise an exported object is refused or keyed by id on import.
	let columns = vec![
		column(0, "mint", Some(DictionaryId(1))),
		column(1, "day", None),
		column(2, "pool", Some(DictionaryId(2))),
	];
	let declared =
		vec![PartitionColumn::value("mint"), PartitionColumn::stored("day"), PartitionColumn::stored("pool")];

	assert_eq!(declare_partition_by(&declared, &columns), "dictionary::value(mint), day, dictionary::id(pool)");
}
