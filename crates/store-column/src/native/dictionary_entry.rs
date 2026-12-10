// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::dictionary::DictionaryEntryId;

pub(super) const DICTIONARY_ENTRY_WIDTH: usize = 17;

pub(super) fn encode(entry: DictionaryEntryId) -> [u8; DICTIONARY_ENTRY_WIDTH] {
	let (tag, value) = match entry {
		DictionaryEntryId::U8(v) => (0u8, v as u128),
		DictionaryEntryId::U16(v) => (1u8, v as u128),
		DictionaryEntryId::U32(v) => (2u8, v as u128),
		DictionaryEntryId::U64(v) => (3u8, v as u128),
		DictionaryEntryId::U128(v) => (4u8, v),
	};
	let mut row = [0u8; DICTIONARY_ENTRY_WIDTH];
	row[0] = tag;
	row[1..].copy_from_slice(&value.to_le_bytes());
	row
}

pub(super) fn decode(row: &[u8; DICTIONARY_ENTRY_WIDTH]) -> DictionaryEntryId {
	let [tag, value @ ..] = *row;
	let value = u128::from_le_bytes(value);
	match tag {
		0 => DictionaryEntryId::U8(value as u8),
		1 => DictionaryEntryId::U16(value as u16),
		2 => DictionaryEntryId::U32(value as u32),
		3 => DictionaryEntryId::U64(value as u64),
		4 => DictionaryEntryId::U128(value),
		other => panic!("dictionary entry row has width byte {other}, expected 0 to 4"),
	}
}
