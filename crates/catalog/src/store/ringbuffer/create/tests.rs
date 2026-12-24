// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		id::{durability::Durability, object::NamespaceId},
		ringbuffer::RingBuffer,
		storage::StorageId,
	},
	key::namespace::NamespaceRingBufferKey,
};
use reifydb_testing::engine::{TestAdminTransaction, create_test_admin_transaction};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use super::*;
use crate::{
	cache::{CatalogCache, load::CatalogCacheLoader},
	store::ringbuffer::shape::ringbuffer_namespace,
	test_utils::ensure_test_namespace,
};

#[test]
fn test_create_simple_ringbuffer() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("trades"),
		capacity: 1000,
		columns: vec![
			RingBufferColumnToCreate {
				name: Fragment::internal("symbol"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Utf8),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
			RingBufferColumnToCreate {
				name: Fragment::internal("price"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Float64),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
		],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	let result = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	assert!(result.id.number() > 0);
	assert_eq!(result.namespace, test_namespace.id());
	assert_eq!(result.name, "trades");
	assert_eq!(result.capacity, 1000);
	assert_eq!(result.columns.len(), 2);
	assert_eq!(result.columns[0].name, "symbol");
	assert_eq!(result.columns[1].name, "price");
	assert_eq!(result.primary_key, None);
}

#[test]
fn test_create_ringbuffer_empty_columns() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("empty_buffer"),
		capacity: 100,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	let result = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	assert!(result.id.number() > 0);
	assert_eq!(result.namespace, test_namespace.id());
	assert_eq!(result.name, "empty_buffer");
	assert_eq!(result.capacity, 100);
	assert_eq!(result.columns.len(), 0);
}

#[test]
fn test_create_duplicate_ringbuffer() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("test_ringbuffer"),
		capacity: 50,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	let result = CatalogStore::create_ringbuffer(&mut txn, to_create.clone()).unwrap();
	assert!(result.id.number() > 0);
	assert_eq!(result.namespace, test_namespace.id());
	assert_eq!(result.name, "test_ringbuffer");

	let err = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_005");
}

#[test]
fn test_ringbuffer_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("buffer1"),
		capacity: 10,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	let to_create = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("buffer2"),
		capacity: 20,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	let links: Vec<_> = txn
		.range(NamespaceRingBufferKey::full_scan(test_namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let link = &links[0];
	let bytes = &link.bytes;
	let id2 = ringbuffer_namespace::get_id(EncodedCatalogRow::view(bytes));
	assert!(id2 > 0);
	assert_eq!(ringbuffer_namespace::get_name(EncodedCatalogRow::view(bytes)), "buffer2");

	let link = &links[1];
	let bytes = &link.bytes;
	let id1 = ringbuffer_namespace::get_id(EncodedCatalogRow::view(bytes));
	assert!(id2 > id1);
	assert_eq!(ringbuffer_namespace::get_name(EncodedCatalogRow::view(bytes)), "buffer1");
}

#[test]
fn test_create_ringbuffer_with_metadata() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("metadata_buffer"),
		capacity: 500,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	let result = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	let metadata = CatalogStore::find_partition_metadata(&mut Transaction::Admin(&mut txn), &result, &[None])
		.unwrap()[0]
		.expect("Metadata should exist");

	assert_eq!(metadata, RingBufferMetadata::default());
}

#[test]
fn test_create_multiple_ringbuffers_with_different_capacities() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let small = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("small_buffer"),
		capacity: 10,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};
	let small_result = CatalogStore::create_ringbuffer(&mut txn, small).unwrap();
	assert_eq!(small_result.capacity, 10);

	let medium = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("medium_buffer"),
		capacity: 1000,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};
	let medium_result = CatalogStore::create_ringbuffer(&mut txn, medium).unwrap();
	assert_eq!(medium_result.capacity, 1000);

	let large = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("large_buffer"),
		capacity: 1000000,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};
	let large_result = CatalogStore::create_ringbuffer(&mut txn, large).unwrap();
	assert_eq!(large_result.capacity, 1000000);

	assert_ne!(small_result.id, medium_result.id);
	assert_ne!(medium_result.id, large_result.id);
	assert_ne!(small_result.id, large_result.id);
}

#[test]
fn test_create_ringbuffer_preserves_column_order() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let columns = vec![
		RingBufferColumnToCreate {
			fragment: Fragment::None,
			name: Fragment::internal("first"),
			constraint: TypeConstraint::of(ValueType::Uint64),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
		RingBufferColumnToCreate {
			fragment: Fragment::None,
			name: Fragment::internal("second"),
			constraint: TypeConstraint::of(ValueType::Uint128),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
		RingBufferColumnToCreate {
			fragment: Fragment::None,
			name: Fragment::internal("third"),
			constraint: TypeConstraint::of(ValueType::Uint32),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
	];

	let to_create = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("ordered_buffer"),
		capacity: 100,
		columns: columns.clone(),
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	let result = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	assert_eq!(result.columns.len(), 3);
	assert_eq!(result.columns[0].name, "first");
	assert_eq!(result.columns[0].index.0, 0);
	assert_eq!(result.columns[1].name, "second");
	assert_eq!(result.columns[1].index.0, 1);
	assert_eq!(result.columns[2].name, "third");
	assert_eq!(result.columns[2].index.0, 2);
}

use reifydb_model::common::TimeSource;

use crate::CatalogStore;

#[test]
fn a_ringbuffer_round_trips_its_populator() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let created = CatalogStore::create_ringbuffer(
		&mut txn,
		RingBufferToCreate {
			namespace: namespace.id(),
			name: Fragment::internal("recent"),
			capacity: 100,
			columns: vec![],
			partition_by: vec![],
			time: TimeSource::Event {
				ts: "at".to_string(),
			},
			durability: Durability::Persistent,
		},
	)
	.unwrap();

	assert_eq!(created.time.ts(), Some("at"));

	let loaded = CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("ringbuffer must be findable after creation");
	assert_eq!(
		loaded.time,
		TimeSource::Event {
			ts: "at".to_string()
		}
	);
}

#[test]
fn a_bare_ringbuffer_round_trips_as_processing() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let created = CatalogStore::create_ringbuffer(
		&mut txn,
		RingBufferToCreate {
			namespace: namespace.id(),
			name: Fragment::internal("plain"),
			capacity: 10,
			columns: vec![],
			partition_by: vec![],
			time: TimeSource::Processing,
			durability: Durability::Persistent,
		},
	)
	.unwrap();

	assert_eq!(created.time, TimeSource::Processing);
	assert_eq!(created.time.ts(), None);
}

fn ringbuffer_with(name: &str, durability: Durability) -> (TestAdminTransaction, NamespaceId, RingBuffer) {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn).id();
	let created = CatalogStore::create_ringbuffer(
		&mut txn,
		RingBufferToCreate {
			namespace,
			name: Fragment::internal(name),
			capacity: 10,
			columns: vec![],
			partition_by: vec![],
			time: TimeSource::Processing,
			durability,
		},
	)
	.unwrap();
	(txn, namespace, created)
}

#[test]
fn a_ringbuffer_created_volatile_gets_a_volatile_id_without_a_ttl() {
	// Without this a volatile ring buffer still needs a row ttl and the two settings are not independent.
	let (mut txn, _, created) = ringbuffer_with("mem", Durability::Volatile);
	assert_eq!(created.id.durability(), Durability::Volatile);
	let settings =
		CatalogStore::find_row_settings(&mut Transaction::Admin(&mut txn), StorageId::RingBuffer(created.id));
	assert_eq!(settings.unwrap(), None);
}

#[test]
fn a_ringbuffer_created_persistent_gets_a_persistent_id() {
	// Without the declared durability reaching the id every ring buffer would be created with one fixed durability.
	let (_txn, _, created) = ringbuffer_with("disk", Durability::Persistent);
	assert_eq!(created.id.durability(), Durability::Persistent);
}

#[test]
fn a_volatile_ringbuffer_is_found_volatile_by_id_and_by_name_after_a_cache_reload() {
	// Without the durability byte in the own row and the name link row a reloaded ring buffer reports persistent.
	let (mut txn, namespace, created) = ringbuffer_with("mem", Durability::Volatile);
	let rx = &mut Transaction::Admin(&mut txn);

	let by_id = CatalogStore::find_ringbuffer(rx, created.id).unwrap().expect("found by id");
	assert_eq!(by_id.id, created.id);
	let by_name = CatalogStore::find_ringbuffer_by_name(rx, namespace, "mem").unwrap().expect("found by name");
	assert_eq!(by_name.id, created.id);

	let cache = CatalogCache::new();
	CatalogCacheLoader::load_all(rx, &cache).unwrap();
	let cached = cache.find_ringbuffer_at(created.id, CommitVersion(u64::MAX)).expect("ring buffer in the cache");
	assert_eq!(cached.id.durability(), Durability::Volatile);
	let named =
		cache.find_ringbuffer_by_name_at(namespace, "mem", CommitVersion(u64::MAX)).expect("name in the cache");
	assert_eq!(named.id, created.id);
}
