// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::value::{
	constraint::TypeConstraint,
	dictionary::{DictionaryEntryId, DictionaryId},
	value_type::{interned::TypeRef, type_spec::TypeSpec},
};

use super::*;
use crate::{
	interface::catalog::{column::ColumnIndex, id::column::ColumnId},
	partition::{PARTITION_KEY_LIMIT, partition_of_exact_values},
};

const MINTS: DictionaryId = DictionaryId(1);
const LONG_MINT: &str = "So11111111111111111111111111111111111111112";

struct Mints {
	entries: HashMap<u128, Value>,
	calls: usize,
}

impl Mints {
	fn of(entries: &[(u32, &str)]) -> Self {
		Self {
			entries: entries.iter().map(|(id, text)| (u128::from(*id), Value::utf8(*text))).collect(),
			calls: 0,
		}
	}
}

impl DecodeIds for Mints {
	fn decode_ids(&mut self, dictionary: DictionaryId, ids: &[Value]) -> Result<Vec<Value>, ValueError> {
		assert_eq!(dictionary, MINTS, "only the partition column's own dictionary may be read");
		self.calls += 1;
		ids.iter()
			.map(|id| match id {
				Value::DictionaryId(id, _) => {
					self.entries.get(&id.to_u128()).cloned().ok_or_else(|| {
						internal_error!("dictionary has no entry for id {}", id.to_u128())
					})
				}
				Value::None {
					..
				} => Ok(Value::none_of(ValueType::Utf8)),
				other => Err(internal_error!(
					"dictionary column holds {} instead of an id",
					other.get_type()
				)),
			})
			.collect()
	}
}

struct Short;

impl DecodeIds for Short {
	fn decode_ids(&mut self, _dictionary: DictionaryId, _ids: &[Value]) -> Result<Vec<Value>, ValueError> {
		Ok(Vec::new())
	}
}

fn columns() -> Vec<Column> {
	vec![
		Column {
			id: ColumnId(1),
			name: "mint".to_string(),
			constraint: TypeConstraint::dictionary(
				MINTS,
				ValueType::Uint32,
				TypeSpec::bare(ValueType::Utf8),
			),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: Some(MINTS),
		},
		Column {
			id: ColumnId(2),
			name: "day".to_string(),
			constraint: TypeConstraint::of(ValueType::Int32),
			properties: vec![],
			index: ColumnIndex(1),
			auto_increment: false,
			dictionary_id: None,
		},
	]
}

fn id(id: u32) -> Value {
	DictionaryEntryId::U32(id).to_value(TypeRef::UTF8)
}

fn by_value() -> PartitionLayout {
	PartitionLayout::of(&columns(), &[PartitionColumn::value("mint")])
}

fn by_id() -> PartitionLayout {
	PartitionLayout::of(&columns(), &[PartitionColumn::stored("mint")])
}

#[test]
fn a_value_column_keys_the_decoded_string_and_never_the_id() {
	// the key part must be the encoding of the string, otherwise a string filter cannot address the partition.
	let mut mints = Mints::of(&[(7, "aa")]);

	let partitions = by_value().partitions(&mut mints, vec![vec![id(7)]]).unwrap();

	assert_eq!(partitions.rows, vec![partition_of_exact_values(&[Value::utf8("aa")]).unwrap()]);
	assert_ne!(partitions.rows, vec![partition_of_exact_values(&[id(7)]).unwrap()]);
}

#[test]
fn stored_and_value_mode_key_the_same_row_differently() {
	// an unmarked dictionary column must keep keying the entry id, otherwise existing partitions move.
	let mut mints = Mints::of(&[(7, "aa")]);

	let value = by_value().partitions(&mut mints, vec![vec![id(7)]]).unwrap().rows;
	let stored = by_id().partitions(&mut mints, vec![vec![id(7)]]).unwrap().rows;

	assert_eq!(stored, vec![partition_of_exact_values(&[id(7)]).unwrap()]);
	assert_ne!(value, stored);
	assert_eq!(mints.calls, 1, "a column keyed by its id must never read the dictionary");
}

#[test]
fn rows_with_the_same_string_share_one_partition_and_one_dictionary_read() {
	// a batch must decode once, otherwise every row pays a dictionary read.
	let mut mints = Mints::of(&[(7, "aa"), (8, "bb")]);
	let aa = partition_of_exact_values(&[Value::utf8("aa")]).unwrap();
	let bb = partition_of_exact_values(&[Value::utf8("bb")]).unwrap();

	let partitions = by_value().partitions(&mut mints, vec![vec![id(7)], vec![id(8)], vec![id(7)]]).unwrap();

	assert_eq!(partitions.rows, vec![aa.clone(), bb.clone(), aa.clone()]);
	assert_eq!(partitions.distinct, vec![aa, bb]);
	assert_eq!(mints.calls, 1);
}

#[test]
fn an_id_missing_from_the_dictionary_is_an_error() {
	// an unknown id must never fall back to some other key, otherwise the row lands in a partition no reader finds.
	let mut mints = Mints::of(&[(7, "aa")]);

	let err = by_value().partitions(&mut mints, vec![vec![id(9)]]).unwrap_err();

	assert!(err.to_string().contains("no entry for id 9"), "{err}");
}

#[test]
fn a_decoder_that_answers_fewer_values_than_ids_is_an_error() {
	// a short answer must never be zipped, otherwise the tail rows keep their id as the key part.
	let err = by_value().partitions(&mut Short, vec![vec![id(7)]]).unwrap_err();

	assert!(err.to_string().contains("partition column mint decoded 0 values for 1 ids"), "{err}");
}

#[test]
fn a_none_in_a_value_column_keys_a_none_of_the_decoded_type() {
	// none must be typed as the decoded type, otherwise writer and decoder disagree on the none bytes.
	let mut mints = Mints::of(&[]);
	let none = Value::none_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)));
	let layout = by_value();

	let partition = layout.partitions(&mut mints, vec![vec![none]]).unwrap().rows.remove(0);

	assert_eq!(partition, partition_of_values(&[Value::none()], &[ValueType::Utf8]).unwrap());
	assert_eq!(layout.values(&partition).unwrap(), vec![Value::none_of(ValueType::Utf8)]);
}

#[test]
fn a_string_over_the_inline_size_keys_its_full_bytes() {
	// a key over 23 bytes must stay exact, otherwise two long strings with one prefix share a partition.
	let mut mints = Mints::of(&[(1, LONG_MINT), (2, "So11111111111111111111111111111111111111113")]);
	let layout = by_value();

	let partitions = layout.partitions(&mut mints, vec![vec![id(1)], vec![id(2)]]).unwrap();

	assert_eq!(partitions.rows[0], partition_of_exact_values(&[Value::utf8(LONG_MINT)]).unwrap());
	assert_eq!(partitions.distinct.len(), 2);
	assert_eq!(layout.values(&partitions.rows[0]).unwrap(), vec![Value::utf8(LONG_MINT)]);
}

#[test]
fn the_key_limit_applies_to_the_decoded_value() {
	// the limit must count the decoded bytes, otherwise a small id hides a key the envelope cannot hold.
	let long = "x".repeat(PARTITION_KEY_LIMIT + 1);
	let mut mints = Mints::of(&[(1, long.as_str())]);

	let value = by_value().partitions(&mut mints, vec![vec![id(1)]]).unwrap_err();
	let stored = by_id().partitions(&mut mints, vec![vec![id(1)]]);

	assert_eq!(value.diagnostic().code, "PART_007");
	assert!(stored.is_ok(), "the id of a long string must still fit");
}

#[test]
fn a_value_column_reads_back_the_string_from_its_key() {
	// listing partitions must show the decoded value, otherwise a reader sees a string where it expects an id.
	let mut mints = Mints::of(&[(7, "aa")]);
	let layout = PartitionLayout::of(&columns(), &[PartitionColumn::value("mint"), PartitionColumn::stored("day")]);

	let partition = layout.partitions(&mut mints, vec![vec![id(7), Value::Int32(3)]]).unwrap().rows.remove(0);

	assert_eq!(partition, partition_of_exact_values(&[Value::utf8("aa"), Value::Int32(3)]).unwrap());
	assert_eq!(layout.values(&partition).unwrap(), vec![Value::utf8("aa"), Value::Int32(3)]);
}

#[test]
fn a_constant_addresses_the_partition_the_writer_decoded() {
	// reader and writer must build the same bytes, otherwise an equality filter prunes to an empty partition.
	let mut mints = Mints::of(&[(7, "aa")]);
	let layout = by_value();

	let written = layout.partitions(&mut mints, vec![vec![id(7)]]).unwrap().rows.remove(0);

	assert_eq!(layout.partition_of_constants(&[Value::utf8("aa")]).unwrap(), written);
	assert_ne!(layout.partition_of_constants(&[Value::utf8("ab")]).unwrap(), written);
}

#[test]
fn key_cells_are_taken_in_partition_order_not_column_order() {
	// the key must follow the declared order, otherwise two declarations of the same columns share partitions.
	let layout = PartitionLayout::of(&columns(), &[PartitionColumn::stored("day"), PartitionColumn::value("mint")]);
	let row = vec![id(7), Value::Int32(3)];

	assert_eq!(layout.indices(), &[1, 0]);
	assert_eq!(layout.keys_of([row.as_slice()]), vec![vec![Value::Int32(3), id(7)]]);
}

#[test]
#[should_panic(expected = "is keyed by value but has no dictionary")]
fn a_value_marker_on_a_plain_column_never_builds_a_layout() {
	PartitionLayout::of(&columns(), &[PartitionColumn::value("day")]);
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "keys the entry id but was read with the constant")]
fn a_plain_constant_on_an_id_keyed_column_is_refused() {
	by_id().partition_of_constants(&[Value::utf8("aa")]).unwrap();
}
