// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::{dictionary::Dictionary, id::object::NamespaceId},
	value::rows::resolved_values,
};
use reifydb_value::value::{
	Value,
	dictionary::{DictionaryEntryId, DictionaryId},
	value_type::ValueType,
};

fn symbols() -> Dictionary {
	Dictionary {
		id: DictionaryId(7),
		namespace: NamespaceId(1),
		name: "symbols".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	}
}

#[test]
fn a_stored_id_with_no_entry_is_an_error_naming_the_dictionary_and_the_id() {
	// A present id with no entry is corruption; reading it as none puts a none into a column that may not hold one.
	let distinct = [DictionaryEntryId::U32(1), DictionaryEntryId::U32(42)];
	let found = vec![Some(Value::Utf8("sol".to_string())), None];

	let err = resolved_values(&symbols(), &distinct, vec![Some(0), Some(1)], found).unwrap_err();

	let text = format!("{err:?}");
	assert!(text.contains("symbols") && text.contains("42"), "{text}");
}

#[test]
fn resolved_ids_read_their_entries_and_a_none_id_reads_as_a_none_of_the_value_type() {
	// The twin of the refusal: every id with an entry and every none id still decode, in row order.
	let distinct = [DictionaryEntryId::U32(1), DictionaryEntryId::U32(2)];
	let found = vec![Some(Value::Utf8("sol".to_string())), Some(Value::Utf8("usdc".to_string()))];

	let values = resolved_values(&symbols(), &distinct, vec![Some(1), None, Some(0), Some(1)], found).unwrap();

	assert_eq!(
		values,
		vec![
			Value::Utf8("usdc".to_string()),
			Value::none_of(ValueType::Utf8),
			Value::Utf8("sol".to_string()),
			Value::Utf8("usdc".to_string()),
		]
	);
}

#[test]
fn an_answer_of_the_wrong_length_is_an_error() {
	// A short answer would shift every later id onto another id's value.
	let distinct = [DictionaryEntryId::U32(1), DictionaryEntryId::U32(2)];

	let err = resolved_values(&symbols(), &distinct, vec![Some(0)], vec![Some(Value::Utf8("sol".to_string()))]);

	assert!(err.is_err());
}

#[test]
fn id_0_is_the_stored_none_and_reads_as_a_none_of_the_value_type() {
	// A none dictionary cell is stored as id 0, which never has an entry; refusing it would fail every read of a none.
	let distinct = [DictionaryEntryId::U32(0), DictionaryEntryId::U32(1)];
	let found = vec![None, Some(Value::Utf8("sol".to_string()))];

	let values = resolved_values(&symbols(), &distinct, vec![Some(0), Some(1)], found).unwrap();

	assert_eq!(values, vec![Value::none_of(ValueType::Utf8), Value::Utf8("sol".to_string())]);
}
