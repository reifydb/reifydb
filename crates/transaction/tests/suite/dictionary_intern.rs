// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc};

use reifydb_core::{
	event::EventBus,
	interface::catalog::{dictionary::Dictionary, id::object::NamespaceId},
};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
	pool::Pools,
};
use reifydb_store_single::SingleStore;
use reifydb_transaction::{
	dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore},
	single::SingleTransaction,
	wal::memory_wal,
};
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	dictionary::DictionaryId,
	value_type::ValueType,
};

fn registry() -> DictionaryAllocatorRegistry {
	let actor_system = ActorSystem::new(Pools::default(), Clock::Real);
	let spawner = actor_system.spawner();
	let bus = EventBus::new(&spawner);
	let wal = memory_wal(Clock::Real).unwrap();
	let single = SingleTransaction::new(SingleStore::testing_memory(), bus, wal, Clock::Real);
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
