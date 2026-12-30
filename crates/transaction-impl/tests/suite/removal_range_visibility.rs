// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! A committed silent removal must be invisible to a later range scan, exactly as it is to a get.
//! Range scans decide what a reader sees; an entry that survives its own removal in the range path
//! but not the point path is a split-brain read the caller cannot detect.

use std::sync::Arc;

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::event::EventBus;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{id::object::TableId, storage::StorageId},
	key::{any::TaggedKey, row::RowKey},
	testing::ProfileConfig,
};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{
		RuntimeContext,
		clock::{Clock, MockClock},
		rng::Rng,
		transaction::TransactionContext,
	},
	pool::Pools,
	version_epoch::VersionEpoch,
};
use reifydb_store_multi::MultiStore;
use reifydb_transaction_api::multi::RangeScope;
use reifydb_transaction_impl::{
	multi::transaction::{MultiTransactionImpl, read::MultiReadTransactionImpl, write::MultiWriteTransactionImpl},
	wal::{memory_wal, replay},
};
use reifydb_value::{util::cowvec::CowVec, value::row_number::RowNumber};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn test_engine() -> MultiTransactionImpl {
	let multi_store = MultiStore::testing_memory();
	let actor_system = ActorSystem::new(Pools::default(), Clock::testing());
	let spawner = actor_system.spawner();
	std::mem::forget(actor_system);
	let bus = EventBus::new(&spawner);
	let wal = memory_wal(Clock::Mock(MockClock::from_millis(1000))).unwrap();
	let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));
	MultiTransactionImpl::new(
		multi_store,
		bus,
		spawner,
		Clock::Mock(MockClock::from_millis(1000)),
		VersionEpoch::new(),
		Rng::seeded(42),
		Arc::new(ProfileConfig),
		wal,
		recovery,
	)
	.unwrap()
}

fn coord_key(storage: u64, row: u64) -> RowKey {
	RowKey::new(StorageId::Table(TableId::persistent(storage)), RowNumber(row))
}

fn range_keys(engine: &MultiTransactionImpl, storage: u64) -> Vec<TaggedKey> {
	let query = MultiReadTransactionImpl::new(engine.clone(), engine.generate_transaction_id(), None).unwrap();
	query.range(
		&system_ctx(),
		RowKey::full_scan(StorageId::Table(TableId::persistent(storage))),
		RangeScope::All,
		1024,
	)
	.map(|r| r.unwrap().key)
	.collect()
}

#[test]
fn committed_drop_is_invisible_to_later_range_scan() {
	// The removal contract is a property of the versioned range path, not of any one key kind, so
	// this exercises it through ordinary row keys. Falsified by having the second scan return key_a.
	let engine = test_engine();
	let node = 7u64;
	let key_a = coord_key(node, 1);
	let key_b = coord_key(node, 2);

	let mut tx = MultiWriteTransactionImpl::new(engine.clone(), engine.generate_transaction_id()).unwrap();
	tx.set(vec![(key_a.clone().into(), EncodedBytes(CowVec::new(b"one".to_vec())))]).unwrap();
	tx.set(vec![(key_b.clone().into(), EncodedBytes(CowVec::new(b"two".to_vec())))]).unwrap();
	tx.commit().unwrap();

	// Row keys are keycode-encoded, so a scan returns them by descending row number.
	assert_eq!(
		range_keys(&engine, node),
		vec![key_b.clone().into(), key_a.clone().into()],
		"both entries visible before drop"
	);

	let mut tx = MultiWriteTransactionImpl::new(engine.clone(), engine.generate_transaction_id()).unwrap();
	tx.remove_silent(vec![key_a.clone().into()]).unwrap();
	tx.commit().unwrap();

	assert_eq!(
		range_keys(&engine, node),
		vec![key_b.into()],
		"a committed drop must be invisible to a later range scan"
	);
}
