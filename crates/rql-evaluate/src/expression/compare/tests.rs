// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	dictionary::DictionaryId,
	value_type::{ValueType, field::FieldType, scalar::ScalarType},
};

use super::field_compare_target;

fn id_field(dictionary: Option<DictionaryId>) -> FieldType {
	FieldType {
		dictionary_id: dictionary,
		..FieldType::from(ValueType::DictionaryId(ScalarType::Utf8))
	}
}

fn target(left: Option<DictionaryId>, right: Option<DictionaryId>, equality: bool) -> Option<ValueType> {
	let (left, right) = (id_field(left), id_field(right));
	field_compare_target(
		(&left, &ValueType::DictionaryId(ScalarType::Utf8)),
		(&right, &ValueType::DictionaryId(ScalarType::Utf8)),
		equality,
	)
}

#[test]
fn ids_compare_as_ids_only_for_equality_within_one_dictionary() {
	let (syms, other) = (DictionaryId(1), DictionaryId(2));
	assert_eq!(target(Some(syms), Some(syms), true), Some(ValueType::DictionaryId(ScalarType::Utf8)));
	assert_eq!(target(Some(syms), Some(other), true), None);
	assert_eq!(target(Some(syms), Some(syms), false), None);
	assert_eq!(target(Some(syms), None, true), None);
	assert_eq!(target(None, None, true), None);
}
