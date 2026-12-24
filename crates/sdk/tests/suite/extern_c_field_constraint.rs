// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_sdk::flow::operator::extern_c::binding::marshal::field_constraint;
use reifydb_value::value::{
	dictionary::DictionaryId,
	value_type::{ValueType, field::FieldType},
};

const MINTS: DictionaryId = DictionaryId(7);

fn field(value_type: ValueType, optional: bool, dictionary_id: Option<DictionaryId>) -> FieldType {
	FieldType {
		value_type,
		optional,
		bytes_max: None,
		dictionary_id,
		sumtype: None,
		none_only: false,
	}
}

#[test]
fn an_optional_column_crosses_extern_c_with_an_optional_shape() {
	// An optional column must stay optional across extern-C, otherwise a none cell cannot be carried.
	let id_types = HashMap::from([(MINTS, ValueType::Uint32)]);
	let optional = |value_type, dictionary| {
		field_constraint("c", &field(value_type, true, dictionary), &id_types).unwrap().is_optional()
	};
	let bare = |value_type, dictionary| {
		field_constraint("c", &field(value_type, false, dictionary), &id_types).unwrap().is_optional()
	};
	assert!(optional(ValueType::Int32, None));
	assert!(optional(ValueType::dictionary_id_bare(ValueType::Utf8), Some(MINTS)));
	assert!(!bare(ValueType::Int32, None));
	assert!(!bare(ValueType::dictionary_id_bare(ValueType::Utf8), Some(MINTS)));
	let dictionary = field_constraint(
		"c",
		&field(ValueType::dictionary_id_bare(ValueType::Utf8), true, Some(MINTS)),
		&id_types,
	)
	.unwrap();
	assert_eq!(dictionary.storage_type(), ValueType::Uint32);
}

#[test]
fn a_dictionary_id_column_with_no_dictionary_fails_the_extern_c_shape() {
	// A dictionary id column must name a known dictionary, never fall back to a made up dictionary or id type.
	let id_types = HashMap::from([(MINTS, ValueType::Uint32)]);
	assert!(field_constraint("c", &field(ValueType::dictionary_id_bare(ValueType::Utf8), false, None), &id_types)
		.is_err());
	assert!(field_constraint(
		"c",
		&field(ValueType::dictionary_id_bare(ValueType::Utf8), false, Some(DictionaryId(8))),
		&id_types
	)
	.is_err());
}
