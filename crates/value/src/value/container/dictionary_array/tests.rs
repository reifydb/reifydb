// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn boundaries() -> Vec<DictionaryEntryId> {
	vec![
		DictionaryEntryId::U1(0),
		DictionaryEntryId::U1(u8::MAX),
		DictionaryEntryId::U2(0),
		DictionaryEntryId::U2(u16::MAX),
		DictionaryEntryId::U4(0),
		DictionaryEntryId::U4(u32::MAX),
		DictionaryEntryId::U8(0),
		DictionaryEntryId::U8(u64::MAX),
		DictionaryEntryId::U16(0),
		DictionaryEntryId::U16(u128::MAX),
	]
}

#[test]
fn every_width_round_trips_at_zero_and_its_max() {
	let entries = boundaries();
	for entry in &entries {
		assert_eq!(decode(&encode(*entry)), *entry);
	}
	let array = dictionary_array(entries.clone());
	assert_eq!(array.value_length() as usize, DICTIONARY_ENTRY_WIDTH);
	assert_eq!(array.len(), entries.len());
	assert_eq!(iter(&array).collect::<Vec<_>>(), entries);
	for (i, entry) in entries.iter().enumerate() {
		assert_eq!(get(&array, i), Some(*entry));
		assert_eq!(get_value(&array, i), Value::DictionaryId(*entry));
	}
	assert_eq!(get(&array, entries.len()), None);
	assert_eq!(get_value(&array, entries.len()), Value::none_of(ValueType::DictionaryId));
}

#[test]
fn row_layout_is_width_byte_then_little_endian_u128() {
	let row = encode(DictionaryEntryId::U4(0x0102_0304));
	assert_eq!(row, [2, 4, 3, 2, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
	let row = encode(DictionaryEntryId::U16(u128::MAX));
	assert_eq!(row[0], 4);
	assert!(row[1..].iter().all(|&b| b == 0xff));
}

#[test]
fn all_zero_row_reads_the_default_entry() {
	assert_eq!(decode(&[0; DICTIONARY_ENTRY_WIDTH]), DictionaryEntryId::U1(0));
	assert_eq!(decode(&[0; DICTIONARY_ENTRY_WIDTH]), DictionaryEntryId::default());
	let mut buffer = MutableBuffer::new(0);
	buffer.extend_zeros(DICTIONARY_ENTRY_WIDTH * 2);
	let array = from_buffer(DICTIONARY_ENTRY_WIDTH, buffer);
	assert_eq!(iter(&array).collect::<Vec<_>>(), [DictionaryEntryId::U1(0); 2]);
}

#[test]
#[should_panic(expected = "width byte 5")]
fn bad_width_byte_panics_naming_the_byte() {
	let mut row = [0; DICTIONARY_ENTRY_WIDTH];
	row[0] = 5;
	decode(&row);
}

#[test]
#[should_panic(expected = "not a whole number of 17 byte rows")]
fn partial_row_buffer_is_refused() {
	let mut buffer = MutableBuffer::new(0);
	push_entry(&mut buffer, DictionaryEntryId::U2(7));
	buffer.push(0u8);
	from_buffer(DICTIONARY_ENTRY_WIDTH, buffer);
}

#[test]
#[should_panic(expected = "must hold 17 byte values")]
fn wrong_width_array_is_refused() {
	let array = FixedSizeBinaryArray::new(16, vec![0u8; 32].into(), None);
	get(&array, 0);
}
