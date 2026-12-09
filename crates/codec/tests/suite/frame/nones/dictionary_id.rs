// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, dictionary::DictionaryEntryId, value_type::ValueType};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<DictionaryEntryId>) -> ColumnData {
	data(ValueType::DictionaryId, v.into_iter().map(Value::DictionaryId))
}

crate::nones_tests! {
	values: vec![
		DictionaryEntryId::U16(1),
		DictionaryEntryId::U16(1000),
		DictionaryEntryId::U16(1_000_000),
		DictionaryEntryId::U16(0),
		DictionaryEntryId::U16(u16::MAX as u128),
	],
	inner_type: ValueType::DictionaryId,
}
