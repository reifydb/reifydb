// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, FixedSizeBinaryArray};
use arrow_buffer::MutableBuffer;

use crate::value::{
	Value,
	container::fixed_array::{assert_whole_rows, from_buffer},
	dictionary::DictionaryEntryId,
	value_type::ValueType,
};

pub const DICTIONARY_ENTRY_WIDTH: usize = 17;

pub fn encode(entry: DictionaryEntryId) -> [u8; DICTIONARY_ENTRY_WIDTH] {
	let (tag, value) = match entry {
		DictionaryEntryId::U1(v) => (0u8, v as u128),
		DictionaryEntryId::U2(v) => (1u8, v as u128),
		DictionaryEntryId::U4(v) => (2u8, v as u128),
		DictionaryEntryId::U8(v) => (3u8, v as u128),
		DictionaryEntryId::U16(v) => (4u8, v),
	};
	let mut row = [0u8; DICTIONARY_ENTRY_WIDTH];
	row[0] = tag;
	row[1..].copy_from_slice(&value.to_le_bytes());
	row
}

pub fn decode(row: &[u8; DICTIONARY_ENTRY_WIDTH]) -> DictionaryEntryId {
	let [tag, value @ ..] = *row;
	let value = u128::from_le_bytes(value);
	match tag {
		0 => DictionaryEntryId::U1(value as u8),
		1 => DictionaryEntryId::U2(value as u16),
		2 => DictionaryEntryId::U4(value as u32),
		3 => DictionaryEntryId::U8(value as u64),
		4 => DictionaryEntryId::U16(value),
		other => panic!("dictionary entry row has width byte {other}, expected 0 to 4"),
	}
}

fn rows(array: &FixedSizeBinaryArray) -> &[[u8; DICTIONARY_ENTRY_WIDTH]] {
	assert_eq!(
		array.value_length() as usize,
		DICTIONARY_ENTRY_WIDTH,
		"dictionary id column must hold {DICTIONARY_ENTRY_WIDTH} byte values, found {}",
		array.value_length()
	);
	assert_whole_rows(DICTIONARY_ENTRY_WIDTH, array.value_data().len());
	array.value_data()[..array.len() * DICTIONARY_ENTRY_WIDTH].as_chunks::<DICTIONARY_ENTRY_WIDTH>().0
}

pub fn push_entry(buffer: &mut MutableBuffer, entry: DictionaryEntryId) {
	buffer.extend_from_slice(&encode(entry));
}

pub fn dictionary_array(values: impl IntoIterator<Item = DictionaryEntryId>) -> FixedSizeBinaryArray {
	let values = values.into_iter();
	let mut buffer = MutableBuffer::with_capacity(values.size_hint().0 * DICTIONARY_ENTRY_WIDTH);
	for entry in values {
		push_entry(&mut buffer, entry);
	}
	from_buffer(DICTIONARY_ENTRY_WIDTH, buffer)
}

pub fn iter(array: &FixedSizeBinaryArray) -> impl ExactSizeIterator<Item = DictionaryEntryId> + '_ {
	rows(array).iter().map(decode)
}

pub fn get(array: &FixedSizeBinaryArray, index: usize) -> Option<DictionaryEntryId> {
	rows(array).get(index).map(decode)
}

pub fn get_value(array: &FixedSizeBinaryArray, index: usize) -> Value {
	get(array, index).map(Value::DictionaryId).unwrap_or(Value::none_of(ValueType::DictionaryId))
}

pub fn as_string(array: &FixedSizeBinaryArray, index: usize) -> String {
	get(array, index).map(|id| id.to_string()).unwrap_or_else(|| "none".to_string())
}

#[cfg(test)]
mod tests;
