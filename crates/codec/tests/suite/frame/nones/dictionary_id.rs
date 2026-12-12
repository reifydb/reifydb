// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	dictionary::DictionaryEntryId,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<DictionaryEntryId>) -> ColumnData {
	data(
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
		v.into_iter().map(|entry| Value::dictionary_id(entry, TypeSpec::bare(ValueType::Utf8))),
	)
}

crate::nones_tests! {
	values: vec![
		DictionaryEntryId::U128(1),
		DictionaryEntryId::U128(1000),
		DictionaryEntryId::U128(1_000_000),
		DictionaryEntryId::U128(0),
		DictionaryEntryId::U128(u16::MAX as u128),
	],
	inner_type: ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
}
