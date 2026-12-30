// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::ringbuffer::{RingBufferColumnToCreate, RingBufferToCreate};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::id::{
		buffer::{QueueId, RingBufferId, SeriesId},
		durability::Durability,
		object::{TableId, ViewId},
	},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use super::*;
use crate::{
	cache::CatalogCache,
	catalog::CatalogImpl,
	test_utils::{ensure_test_namespace, ensure_test_ringbuffer, ensure_test_table},
};

fn record_present(txn: &mut AdminTransaction, key: TaggedKey) -> bool {
	txn.get(&[key]).unwrap().pop().flatten().is_some()
}

fn create_ringbuffer(txn: &mut AdminTransaction) -> RingBufferId {
	let namespace = ensure_test_namespace(txn);
	CatalogImpl::new(CatalogCache::new())
		.create_ringbuffer(
			txn,
			RingBufferToCreate {
				name: Fragment::internal("rb"),
				namespace: namespace.id(),
				columns: vec![RingBufferColumnToCreate {
					name: Fragment::internal("v"),
					fragment: Fragment::internal("v"),
					constraint: TypeConstraint::of(ValueType::Int32),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				}],
				capacity: 1,
				partition_by: vec![],
				time: TimeSource::Processing,
				durability: Durability::Persistent,
			},
		)
		.unwrap()
		.id
}

#[test]
fn a_record_that_is_not_one_known_byte_is_an_error() {
	let mut txn = create_test_admin_transaction();
	let created = ensure_test_ringbuffer(&mut txn);
	txn.set(vec![(RingBufferEvictionKey::new(created.id).into(), EncodedBytes(CowVec::new(vec![7])))]).unwrap();
	assert!(CatalogStore::find_ttl_eviction(&mut Transaction::Admin(&mut txn), StorageId::RingBuffer(created.id))
		.is_err());
}

fn record_byte(txn: &mut AdminTransaction, key: TaggedKey) -> Option<Vec<u8>> {
	txn.get(&[key]).unwrap().pop().flatten().map(|row| row.bytes.as_slice().to_vec())
}

fn ttl_eviction(txn: &mut AdminTransaction, storage: StorageId) -> EvictionVisibility {
	CatalogStore::find_ttl_eviction(&mut Transaction::Admin(txn), storage).unwrap()
}

#[test]
fn a_ttl_visible_record_round_trips_for_every_storage_kind() {
	let mut txn = create_test_admin_transaction();
	for (storage, key) in [
		(
			StorageId::Table(TableId::persistent(42)),
			TaggedKey::from(TableEvictionKey::new(TableId::persistent(42))),
		),
		(StorageId::View(ViewId(43)), ViewEvictionKey::new(ViewId(43)).into()),
		(
			StorageId::RingBuffer(RingBufferId::persistent(44)),
			RingBufferEvictionKey::new(RingBufferId::persistent(44)).into(),
		),
		(StorageId::Series(SeriesId::persistent(45)), SeriesEvictionKey::new(SeriesId::persistent(45)).into()),
	] {
		assert_eq!(ttl_eviction(&mut txn, storage), EvictionVisibility::Silent, "absent record reads silent");
		CatalogStore::store_ttl_eviction(&mut txn, storage, EvictionVisibility::Visible).unwrap();
		assert_eq!(record_byte(&mut txn, key), Some(vec![0b10]), "ttl visible is bit 1 only");
		assert_eq!(ttl_eviction(&mut txn, storage), EvictionVisibility::Visible);
	}
}

#[test]
fn a_silent_ttl_writes_no_record() {
	let mut txn = create_test_admin_transaction();
	let storage = StorageId::Table(TableId::persistent(42));
	CatalogStore::store_ttl_eviction(&mut txn, storage, EvictionVisibility::Silent).unwrap();
	assert!(!record_present(&mut txn, TableEvictionKey::new(TableId::persistent(42)).into()));
}

#[test]
fn a_queue_never_holds_a_ttl_record() {
	let mut txn = create_test_admin_transaction();
	let storage = StorageId::Queue(QueueId(42));
	CatalogStore::store_ttl_eviction(&mut txn, storage, EvictionVisibility::Visible).unwrap();
	assert_eq!(ttl_eviction(&mut txn, storage), EvictionVisibility::Silent);
}

#[test]
fn an_unknown_flag_bit_is_an_error_for_the_ttl_read_too() {
	let mut txn = create_test_admin_transaction();
	txn.set(vec![(TableEvictionKey::new(TableId::persistent(42)).into(), EncodedBytes(CowVec::new(vec![0b100])))])
		.unwrap();
	assert!(CatalogStore::find_ttl_eviction(
		&mut Transaction::Admin(&mut txn),
		StorageId::Table(TableId::persistent(42))
	)
	.is_err());
}

#[test]
fn dropping_a_table_removes_its_ttl_record() {
	let mut txn = create_test_admin_transaction();
	let table = ensure_test_table(&mut txn);
	CatalogStore::store_ttl_eviction(&mut txn, StorageId::Table(table.id), EvictionVisibility::Visible).unwrap();
	assert!(record_present(&mut txn, TableEvictionKey::new(table.id).into()));
	CatalogStore::drop_table(&mut txn, table.id).unwrap();
	assert!(!record_present(&mut txn, TableEvictionKey::new(table.id).into()));
}

#[test]
fn dropping_a_ttl_visible_ringbuffer_removes_its_record() {
	let mut txn = create_test_admin_transaction();
	let id = create_ringbuffer(&mut txn);
	CatalogStore::store_ttl_eviction(&mut txn, StorageId::RingBuffer(id), EvictionVisibility::Visible).unwrap();
	assert!(record_present(&mut txn, RingBufferEvictionKey::new(id).into()));
	CatalogStore::drop_ringbuffer(&mut txn, id).unwrap();
	assert!(!record_present(&mut txn, RingBufferEvictionKey::new(id).into()));
}
