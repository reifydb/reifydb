// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::key::namespace::NamespaceRingBufferKey;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use super::*;
use crate::{store::ringbuffer::shape::ringbuffer_namespace, test_utils::ensure_test_namespace};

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
				constraint: TypeConstraint::unconstrained(ValueType::Utf8),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
			RingBufferColumnToCreate {
				name: Fragment::internal("price"),
				fragment: Fragment::None,
				constraint: TypeConstraint::unconstrained(ValueType::Float64),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
		],
		partition_by: vec![],
		time: TimeSource::Processing,
	};

	let result = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	assert!(result.id.0 > 0);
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
	};

	let result = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	assert!(result.id.0 > 0);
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
	};

	let result = CatalogStore::create_ringbuffer(&mut txn, to_create.clone()).unwrap();
	assert!(result.id.0 > 0);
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
	};

	CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	let to_create = RingBufferToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("buffer2"),
		capacity: 20,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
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
			constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
		RingBufferColumnToCreate {
			fragment: Fragment::None,
			name: Fragment::internal("second"),
			constraint: TypeConstraint::unconstrained(ValueType::Uint128),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
		RingBufferColumnToCreate {
			fragment: Fragment::None,
			name: Fragment::internal("third"),
			constraint: TypeConstraint::unconstrained(ValueType::Uint32),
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

use reifydb_core::common::TimeSource;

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
		},
	)
	.unwrap();

	assert_eq!(created.time, TimeSource::Processing);
	assert_eq!(created.time.ts(), None);
}
