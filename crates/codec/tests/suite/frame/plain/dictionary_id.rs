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

crate::plain_tests! {
	typical: vec![
		DictionaryEntryId::U128(1),
		DictionaryEntryId::U128(1000),
		DictionaryEntryId::U128(1_000_000),
		DictionaryEntryId::U128(1_000_000_000_000),
	],
	boundary: vec![
		DictionaryEntryId::U128(0),
		DictionaryEntryId::U128(u8::MAX as u128),
		DictionaryEntryId::U128(u16::MAX as u128),
		DictionaryEntryId::U128(u32::MAX as u128),
		DictionaryEntryId::U128(u64::MAX as u128),
		DictionaryEntryId::U128(u128::MAX),
	],
	single: DictionaryEntryId::U128(1),
}
