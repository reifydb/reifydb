// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::super::tests::{config, rejected};
use crate::value::{
	Value,
	dictionary::DictionaryEntryId,
	value_type::{ValueType, type_spec::TypeSpec},
};

#[test]
fn casts_dictionary_id_values() {
	let id = DictionaryEntryId::U32(42);
	let cfg = config(vec![("id", Value::dictionary_id(id, TypeSpec::bare(ValueType::Utf8)))]);
	assert_eq!(cfg.dictionary_id("id").unwrap(), Some(id));
}

#[test]
fn maps_unsigned_integers_by_width() {
	let cfg = config(vec![("u1", Value::Uint8(7)), ("u4", Value::Uint32(42)), ("u16", Value::Uint128(99))]);
	assert_eq!(cfg.dictionary_id("u1").unwrap(), Some(DictionaryEntryId::U8(7)));
	assert_eq!(cfg.dictionary_id("u4").unwrap(), Some(DictionaryEntryId::U32(42)));
	assert_eq!(
		cfg.dictionary_id("u16").unwrap(),
		Some(DictionaryEntryId::U128(99)),
		"unsigned integers map to a dictionary id by their width"
	);
}

#[test]
fn rejects_signed_and_non_numeric() {
	let cfg = config(vec![("i", Value::Int32(42)), ("b", Value::Bool(true)), ("s", Value::utf8("42"))]);
	assert_eq!(rejected(cfg.dictionary_id("i"), "i"), "CONV_006", "a signed integer is not a dictionary id");
	assert_eq!(rejected(cfg.dictionary_id("b"), "b"), "CONV_006", "a boolean is not a dictionary id");
	assert_eq!(rejected(cfg.dictionary_id("s"), "s"), "CONV_006", "a string is not a dictionary id");
}

#[test]
fn or_and_require_behavior() {
	let id = DictionaryEntryId::U32(42);
	let default = DictionaryEntryId::U8(0);
	let cfg = config(vec![("present", Value::dictionary_id(id, TypeSpec::bare(ValueType::Utf8)))]);
	assert_eq!(cfg.dictionary_id_or("present", default).unwrap(), id);
	assert_eq!(cfg.dictionary_id_or("absent", default).unwrap(), default);
	assert_eq!(cfg.require_dictionary_id("present").unwrap(), id);
}

#[test]
fn require_errors_when_missing() {
	let cfg = config(vec![]);
	assert_eq!(rejected(cfg.require_dictionary_id("k"), "k"), "CONV_005");
}
