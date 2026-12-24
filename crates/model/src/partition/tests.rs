// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_value::value::{
	constraint::TypeConstraint,
	dictionary::{DictionaryEntryId, DictionaryId},
	value_type::interned::TypeRef,
};

use super::*;
use crate::{
	interface::catalog::{column::ColumnIndex, id::column::ColumnId},
	partition::layout::{DecodeIds, PartitionLayout},
};

fn pool(dictionary_id: Option<DictionaryId>) -> Vec<Column> {
	vec![Column {
		id: ColumnId(1),
		name: "pool".to_string(),
		constraint: TypeConstraint::of(ValueType::Utf8),
		properties: vec![],
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id,
	}]
}

struct NeverDecoded;

impl DecodeIds for NeverDecoded {
	fn decode_ids(&mut self, dictionary: DictionaryId, _ids: &[Value]) -> Result<Vec<Value>, ValueError> {
		panic!("a column keyed by what the row stores must never read dictionary {dictionary:?}")
	}
}

fn keyed(columns: &[Column], key: &[Value]) -> Partition {
	let layout = PartitionLayout::of(columns, &[PartitionColumn::stored("pool")]);
	layout.partitions(&mut NeverDecoded, vec![key.to_vec()]).unwrap().rows.remove(0)
}

#[test]
fn a_dictionary_partition_column_encodes_its_entry_id() {
	let id = DictionaryEntryId::U32(7).to_value(TypeRef::UTF8);
	let partition = keyed(&pool(Some(DictionaryId(1))), from_ref(&id));
	assert_eq!(partition, partition_of_exact_values(&[id]).unwrap());
}

#[test]
fn a_plain_partition_column_encodes_its_plain_value() {
	let value = Value::Utf8("aa".to_string());
	let partition = keyed(&pool(None), from_ref(&value));
	assert_eq!(partition, partition_of_exact_values(&[value]).unwrap());
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "is dictionary-encoded but was keyed from")]
fn a_plain_value_on_a_dictionary_partition_column_is_refused() {
	keyed(&pool(Some(DictionaryId(1))), &[Value::Utf8("aa".to_string())]);
}
