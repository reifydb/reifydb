// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
use reifydb_value::value::{
	Value,
	dictionary::{DictionaryEntryId, DictionaryId},
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::{columns::resolve_dictionary, payload::Payload};

#[test]
fn claim_of_a_dictionary_cell_whose_entry_is_missing_is_an_internal_error() {
	// A defined id with no entry is corruption; claiming it as none would hand a consumer a value that was
	// never written.
	let symbols = Dictionary {
		id: DictionaryId(1),
		namespace: NamespaceId::SYSTEM,
		name: "symbols".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint64,
	};
	let mut payload = Payload::new(TypeSpec::bare(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))), 1);
	payload.push_value(Value::dictionary_id(DictionaryEntryId::U64(5), TypeSpec::bare(ValueType::Utf8)));

	let result = resolve_dictionary(&symbols, payload, TypeSpec::optional(ValueType::Utf8), |_| Ok(vec![None]));

	let err = format!("{:?}", result.expect_err("a missing entry must fail the claim"));
	assert!(err.contains("symbols") && err.contains('5'), "the error must name the dictionary and the id: {err}");
}
