// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_flow::{operator::source::decode_ids, txn::Resolve};
use reifydb_model::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

struct Entries(HashMap<u128, Value>);

impl Resolve for Entries {
	fn dictionary(&mut self, _id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		panic!("decode_ids is handed its dictionary and must never look one up")
	}

	fn resolve(
		&mut self,
		_dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		Ok(ids.iter().map(|id| self.0.get(&id.to_u128()).cloned()).collect())
	}
}

fn symbols() -> Dictionary {
	Dictionary {
		id: DictionaryId(7),
		namespace: NamespaceId(1),
		name: "symbols".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	}
}

fn entries() -> Entries {
	Entries(HashMap::from([(1, Value::Utf8("sol".to_string())), (2, Value::Utf8("usdc".to_string()))]))
}

#[test]
fn a_flow_decode_of_an_id_its_dictionary_lacks_is_an_error() {
	// A present id with no entry must fail the decode, never reach a typed column as a none.
	let ids = [
		Value::dictionary_id(DictionaryEntryId::U32(1), TypeSpec::bare(ValueType::Utf8)),
		Value::dictionary_id(DictionaryEntryId::U32(9), TypeSpec::bare(ValueType::Utf8)),
	];

	let err = decode_ids(&mut entries(), &symbols(), &ids).unwrap_err();

	assert!(format!("{err:?}").contains("has no entry for id 9"), "{err:?}");
}

#[test]
fn a_flow_decode_reads_known_ids_and_keeps_a_none_id_a_none() {
	// The twin of the refusal: known ids decode to their entries and a none id stays a none of the value type.
	let ids = [
		Value::dictionary_id(DictionaryEntryId::U32(2), TypeSpec::bare(ValueType::Utf8)),
		Value::none_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))),
		Value::dictionary_id(DictionaryEntryId::U32(1), TypeSpec::bare(ValueType::Utf8)),
	];

	let values = decode_ids(&mut entries(), &symbols(), &ids).unwrap();

	assert_eq!(
		values,
		vec![Value::Utf8("usdc".to_string()), Value::none_of(ValueType::Utf8), Value::Utf8("sol".to_string())]
	);
}
