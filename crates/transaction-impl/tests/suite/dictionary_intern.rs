// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc};

use reifydb_core::event::EventBus;
use reifydb_model::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
	pool::Pools,
};
use reifydb_store_single::SingleStore;
use reifydb_transaction_api::dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore};
use reifydb_transaction_impl::{single::new_single_transaction, wal::memory_wal};
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	dictionary::DictionaryId,
	value_type::ValueType,
};

fn registry() -> DictionaryAllocatorRegistry {
	let actor_system = ActorSystem::new(Pools::default(), Clock::testing());
	let spawner = actor_system.spawner();
	let bus = EventBus::new(&spawner);
	let wal = memory_wal(Clock::Real).unwrap();
	let single = new_single_transaction(SingleStore::testing_memory(), bus, wal, Clock::Real);
	let ctx = Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)));
	DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(ctx, single)))
}

fn dictionary(value_type: ValueType) -> Dictionary {
	Dictionary {
		id: DictionaryId(1),
		namespace: NamespaceId::SYSTEM,
		name: "symbols".to_string(),
		value_type,
		id_type: ValueType::Uint32,
	}
}

#[test]
fn intern_refuses_a_none() {
	// A none must never get an entry; otherwise a none cell is stored as a defined id.
	let registry = registry();
	let symbols = dictionary(ValueType::Utf8);

	let err = registry
		.intern_batch(&symbols, &[Value::Utf8("sol".to_string()), Value::none_of(ValueType::Utf8)])
		.unwrap_err();

	let text = format!("{err:?}");
	assert!(text.contains("symbols") && text.contains("none"), "{text}");
}

#[test]
fn intern_refuses_a_value_of_another_type() {
	// An entry of another type would decode into a column that cannot hold it, so it must never be stored.
	let registry = registry();
	let symbols = dictionary(ValueType::Utf8);

	let err = registry.intern_batch(&symbols, &[Value::Int32(7)]).unwrap_err();

	let text = format!("{err:?}");
	assert!(text.contains("symbols"), "{text}");
}

#[test]
fn intern_accepts_a_decimal_whatever_scale_it_was_written_with() {
	// A decimal value always reports the max precision, so the type check must never refuse it for that.
	let registry = registry();
	let prices = dictionary(ValueType::decimal(Precision::new(10), Scale::new(4)));
	let price = Value::Decimal(Decimal::from_str("1.5").unwrap());

	let outcomes = registry.intern_batch(&prices, &[price]).unwrap();

	assert_eq!(outcomes.len(), 1);
	assert!(outcomes[0].created);
}

#[test]
fn equal_decimals_at_different_precisions_share_one_id_and_read_back_at_the_dictionary_precision() {
	// Without adopting to the dictionary type, the value's own precision lands in the canonical bytes and splits
	// one value into two ids.
	let registry = registry();
	let prices = dictionary(ValueType::decimal(Precision::new(10), Scale::new(4)));
	let narrow = Value::Decimal(Decimal::from_str("1.5").unwrap().fits(5, 1).unwrap());
	let wide = Value::Decimal(Decimal::from_str("1.5").unwrap().fits(20, 3).unwrap());
	assert_ne!(narrow.get_type(), wide.get_type());

	let outcomes = registry.intern_batch(&prices, &[narrow]).unwrap();
	let again = registry.intern_batch(&prices, &[wide.clone()]).unwrap();
	let found = registry.find(&prices, &[wide]).unwrap();

	assert!(outcomes[0].created);
	assert!(!again[0].created);
	assert_eq!(again[0].id, outcomes[0].id);
	assert_eq!(found[0], Some(outcomes[0].id));
	let bytes = registry.get_batch(&prices, &[outcomes[0].id.to_u128()]).unwrap();
	let read_back: Value = postcard::from_bytes(bytes[0].as_ref().unwrap()).unwrap();
	assert_eq!(read_back.get_type(), prices.value_type);
	assert_eq!(read_back, Value::Decimal(Decimal::from_str("1.5").unwrap().fits(10, 4).unwrap()));
}
