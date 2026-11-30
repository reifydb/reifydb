// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_schema::FieldRef;
use reifydb_core::value::column::builder::ColumnBuilder;
use reifydb_value::value::{dictionary::DictionaryId, value_type::ValueType};

use super::field_compare_target;

fn id_field(dictionary: Option<DictionaryId>) -> FieldRef {
	let mut builder = ColumnBuilder::with_capacity(ValueType::DictionaryId, 0);
	if let Some(dictionary) = dictionary {
		builder.set_dictionary_id(dictionary);
	}
	builder.finish("c").0
}

fn target(left: Option<DictionaryId>, right: Option<DictionaryId>, equality: bool) -> Option<ValueType> {
	let (left, right) = (id_field(left), id_field(right));
	field_compare_target((&left, &ValueType::DictionaryId), (&right, &ValueType::DictionaryId), equality).unwrap()
}

#[test]
fn ids_compare_as_ids_only_for_equality_within_one_dictionary() {
	let (syms, other) = (DictionaryId(1), DictionaryId(2));
	assert_eq!(target(Some(syms), Some(syms), true), Some(ValueType::DictionaryId));
	assert_eq!(target(Some(syms), Some(other), true), None);
	assert_eq!(target(Some(syms), Some(syms), false), None);
	assert_eq!(target(Some(syms), None, true), None);
	assert_eq!(target(None, None, true), None);
}
