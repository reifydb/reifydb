// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_from_u128_u1() {
	let id = DictionaryEntryId::from_u128(42, ValueType::Uint8).unwrap();
	assert_eq!(id, DictionaryEntryId::U8(42));
	assert_eq!(id.to_u128(), 42);
	assert_eq!(id.id_type(), ValueType::Uint8);
}

#[test]
fn test_from_u128_u1_overflow() {
	let err = DictionaryEntryId::from_u128(256, ValueType::Uint8).unwrap_err();
	assert!(err.to_string().contains("DICT_001"));
}

#[test]
fn test_from_u128_u2() {
	let id = DictionaryEntryId::from_u128(1000, ValueType::Uint16).unwrap();
	assert_eq!(id, DictionaryEntryId::U16(1000));
	assert_eq!(id.to_u128(), 1000);
}

#[test]
fn test_from_u128_u4() {
	let id = DictionaryEntryId::from_u128(100_000, ValueType::Uint32).unwrap();
	assert_eq!(id, DictionaryEntryId::U32(100_000));
	assert_eq!(id.to_u128(), 100_000);
}

#[test]
fn test_from_u128_u8() {
	let id = DictionaryEntryId::from_u128(10_000_000_000, ValueType::Uint64).unwrap();
	assert_eq!(id, DictionaryEntryId::U64(10_000_000_000));
	assert_eq!(id.to_u128(), 10_000_000_000);
}

#[test]
fn test_from_u128_u16() {
	let large_value: u128 = u64::MAX as u128 + 1;
	let id = DictionaryEntryId::from_u128(large_value, ValueType::Uint128).unwrap();
	assert_eq!(id, DictionaryEntryId::U128(large_value));
	assert_eq!(id.to_u128(), large_value);
}

#[test]
fn test_display() {
	assert_eq!(format!("{}", DictionaryEntryId::U8(42)), "42");
	assert_eq!(format!("{}", DictionaryEntryId::U64(12345)), "12345");
}
