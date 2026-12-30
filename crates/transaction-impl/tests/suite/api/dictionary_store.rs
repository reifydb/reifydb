// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice, sync::Arc};

use postcard::to_stdvec;
use reifydb_model::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore};
use reifydb_transaction_impl::single::testing_single_transaction;
use reifydb_value::value::{Value, dictionary::DictionaryId, value_type::ValueType};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn mints() -> Dictionary {
	Dictionary {
		id: DictionaryId(16385),
		namespace: NamespaceId::SYSTEM,
		name: "mints".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	}
}

#[test]
fn a_cold_registry_resolves_an_interned_value_through_the_single_store() {
	let single = testing_single_transaction();
	let dictionary = mints();
	let value = Value::Utf8("GvUCjmWSXA5hrTh9smmNA1AU55YCtP9mDLQcrKA1pump".to_string());

	let warm = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(system_ctx(), single.clone())));
	let first = warm.intern_batch(&dictionary, slice::from_ref(&value)).unwrap().remove(0);
	assert!(first.created, "first intern must create a new entry");

	let cold = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(system_ctx(), single.clone())));
	let second = cold.intern_batch(&dictionary, slice::from_ref(&value)).unwrap().remove(0);

	assert_eq!(
		second.id, first.id,
		"a committed entry must be visible to a cold registry through the single store"
	);
	assert!(!second.created, "a cold registry must resolve the durable entry, not remint it");

	let bytes = cold
		.get_batch(&dictionary, slice::from_ref(&first.id.to_u128()))
		.unwrap()
		.remove(0)
		.expect("index row must resolve");
	assert_eq!(
		bytes.as_ref(),
		to_stdvec(&value).unwrap().as_slice(),
		"the index row must decode back to the interned value"
	);
}
