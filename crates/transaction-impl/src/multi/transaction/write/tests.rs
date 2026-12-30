// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::RangeBounds, sync::Arc};

use reifydb_codec::key::{encoded::EncodedKeyRange, serializer::KeySerializer};
use reifydb_core::{
	event::{EventListener, transaction::PostCommitEvent},
	wal::CommitLayer,
};
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	delta::{Delta, SetPre},
	interface::catalog::id::{
		buffer::QueueId,
		object::{TableId, ViewId},
	},
	key::{partition::PartitionKey, queue::QueueDeduplicationKey},
};
use reifydb_runtime::{
	context::{RuntimeContext, transaction::TransactionContext},
	sync::mutex::Mutex,
};
use reifydb_transaction_api::{counting::Counters, interceptor::interceptors::Interceptors};
use reifydb_value::{
	util::cowvec::CowVec,
	value::{duration::Duration, partition::Partition, row_number::RowNumber},
};

use super::*;
use crate::{commit::DeferredFlowCommitImpl, multi::transaction::MultiTransactionImpl};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn test_key(s: &str) -> QueueDeduplicationKey {
	QueueDeduplicationKey::new(QueueId(1), s.as_bytes().iter().map(|b| !b).collect::<Vec<u8>>())
}

fn test_bytes(s: &str) -> EncodedBytes {
	let mut ser = KeySerializer::new();
	ser.extend_str(s);
	EncodedBytes(CowVec::new(ser.finish().as_slice().to_vec()))
}

#[test]
fn commit_version_stays_protected_from_query_done_until_race_until_finalized() {
	let engine = MultiTransactionImpl::testing();
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("race-key").into(), test_bytes("race-value"))]).unwrap();

	let deltas = txn.build_deltas();
	let (commit_version, lsn, at, _) = txn.commit_pending(deltas.clone()).unwrap();
	assert_ne!(commit_version, CommitVersion(0));

	let racer = CommitVersion(commit_version.0 + 1);
	txn.oracle.query.register_in_flight(racer);
	txn.oracle.query.mark_finished(racer);

	let racer_observed = txn.oracle.query.wait_for_mark_timeout(racer, Duration::from_milliseconds(300).unwrap());
	assert!(
		!racer_observed,
		"query done until advanced to {} before commit_version {} was finalized - the \
		 historical-GC cutoff raced past our own not-yet-leased commit version",
		racer.0, commit_version.0
	);

	let result = txn.finalize_commit(commit_version, lsn, at, deltas, |_| {});
	assert_eq!(
		result.unwrap(),
		commit_version,
		"commit of our own freshly-allocated version must succeed even under a racing query done until"
	);
}

fn storage() -> StorageId {
	StorageId::table(TableId::persistent(7))
}

fn row_range_bytes(start: Bound<StorageRowKey>, end: Bound<StorageRowKey>) -> EncodedKeyRange {
	row_bounds_to_typed(storage(), &start, &end).encode()
}

fn partitioned_range_bytes(
	start: Bound<StoragePartitionedRowKey>,
	end: Bound<StoragePartitionedRowKey>,
) -> EncodedKeyRange {
	partitioned_row_bounds_to_typed(storage(), &start, &end).encode()
}

#[test]
fn an_unbounded_row_range_still_spans_exactly_the_storages_own_bytes() {
	let range = row_range_bytes(Bound::Unbounded, Bound::Unbounded);
	assert_eq!(range.start, Bound::Included(RowKey::storage_start(storage())));
	assert_eq!(range.end, Bound::Included(RowKey::storage_end(storage())));

	let range = partitioned_range_bytes(Bound::Unbounded, Bound::Unbounded);
	assert_eq!(range.start, Bound::Included(PartitionedRowKey::storage_start(storage())));
	assert_eq!(range.end, Bound::Included(PartitionedRowKey::storage_end(storage())));
}

#[test]
fn a_bounded_row_range_encodes_the_keys_it_names() {
	let low = StorageRowKey::new(RowNumber(1));
	let high = StorageRowKey::new(RowNumber(9));
	let range = row_range_bytes(Bound::Included(low), Bound::Excluded(high));
	assert_eq!(range.start, Bound::Included(RowKey::encoded(storage(), RowNumber(1))));
	assert_eq!(range.end, Bound::Excluded(RowKey::encoded(storage(), RowNumber(9))));

	let low = StoragePartitionedRowKey::new(Partition::from_encoded(&[3]), RowNumber(1));
	let high = StoragePartitionedRowKey::new(Partition::from_encoded(&[3]), RowNumber(9));
	let range = partitioned_range_bytes(Bound::Excluded(low), Bound::Included(high));
	assert_eq!(
		range.start,
		Bound::Excluded(PartitionedRowKey::encoded(storage(), Partition::from_encoded(&[3]), RowNumber(1)))
	);
	assert_eq!(
		range.end,
		Bound::Included(PartitionedRowKey::encoded(storage(), Partition::from_encoded(&[3]), RowNumber(9)))
	);
}

#[test]
fn a_row_range_contains_the_same_keys_typed_as_its_bytes_do() {
	let rows: Vec<RowNumber> = (0u64..12).map(RowNumber).collect();
	let low = StorageRowKey::new(RowNumber(9));
	let high = StorageRowKey::new(RowNumber(3));
	let cases = [
		(Bound::Unbounded, Bound::Unbounded),
		(Bound::Included(low), Bound::Unbounded),
		(Bound::Excluded(low), Bound::Unbounded),
		(Bound::Excluded(low), Bound::Excluded(high)),
		(Bound::Included(low), Bound::Included(high)),
		(Bound::Unbounded, Bound::Excluded(high)),
		(Bound::Unbounded, Bound::Included(high)),
	];

	for (start, end) in cases {
		let typed = row_bounds_to_typed(storage(), &start, &end);
		let bytes = typed.encode();
		for row in &rows {
			let key = RowKey::new(storage(), *row);
			let encoded = RowKey::encoded(storage(), *row);
			assert_eq!(
				typed.contains(&TaggedKeyBound::Key(TaggedKey::Row(key))),
				bytes.contains(&encoded),
				"row {row:?} in {start:?}..{end:?}"
			);
		}
	}
}

fn committed_with(engine: &MultiTransactionImpl, writes: &[(&str, &str)]) {
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	for (key, bytes) in writes {
		txn.set(vec![(test_key(key).into(), test_bytes(bytes))]).unwrap();
	}
	txn.commit().unwrap();
}

fn stored(engine: &MultiTransactionImpl, key: &str) -> Option<EncodedBytes> {
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.get(&system_ctx(), &[test_key(key).into()]).unwrap().pop().flatten().map(|found| found.bytes().clone())
}

fn resolved_deltas(txn: &mut MultiWriteTransactionImpl) -> Vec<Delta> {
	txn.resolve_removed_after_set().unwrap();
	txn.build_deltas().iter().cloned().collect()
}

#[test]
fn a_committed_key_set_then_removed_without_a_mark_is_deleted_from_storage() {
	let engine = MultiTransactionImpl::testing();
	committed_with(&engine, &[("committed", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("committed").into(), test_bytes("v2"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("committed").into(), None)]).unwrap();
	txn.set(vec![(test_key("fresh").into(), test_bytes("f1"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("fresh").into(), None)]).unwrap();
	txn.commit().unwrap();

	assert_eq!((stored(&engine, "committed"), stored(&engine, "fresh")), (None, None));
}

#[test]
fn set_then_remove_publishes_one_remove_with_the_committed_pre_image() {
	let engine = MultiTransactionImpl::testing();
	committed_with(&engine, &[("committed", "v1"), ("again", "a1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("committed").into(), test_bytes("v2"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("committed").into(), None)]).unwrap();
	txn.set(vec![(test_key("fresh").into(), test_bytes("f1"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("fresh").into(), None)]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("again").into(), None)]).unwrap();
	txn.set(vec![(test_key("again").into(), test_bytes("a2"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("again").into(), None)]).unwrap();

	assert_eq!(
		resolved_deltas(&mut txn),
		vec![
			Delta::remove_announced(test_key("committed").into(), test_bytes("v1")),
			Delta::remove_announced(test_key("again").into(), test_bytes("a1")),
		]
	);
}

#[test]
fn a_key_with_a_known_pre_image_is_neither_read_nor_changed() {
	let engine = MultiTransactionImpl::testing();
	committed_with(&engine, &[("known", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let txn_counters = counted(&mut txn);
	txn.set_with_pre(vec![(test_key("known").into(), test_bytes("v2"), SetPre::Present(test_bytes("v1")))])
		.unwrap();
	txn.remove(&system_ctx(), vec![(test_key("known").into(), None)]).unwrap();

	assert_eq!(
		resolved_deltas(&mut txn),
		vec![Delta::remove_announced(test_key("known").into(), test_bytes("v1"))]
	);
	assert_eq!(txn_counters.snapshot().get_committed_calls, 0);
}

#[test]
fn every_set_then_remove_of_a_commit_is_resolved_by_one_read() {
	let engine = MultiTransactionImpl::testing();
	committed_with(&engine, &[("a", "a1"), ("b", "b1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let txn_counters = counted(&mut txn);
	for key in ["a", "b", "c"] {
		txn.set(vec![(test_key(key).into(), test_bytes("new"))]).unwrap();
		txn.remove(&system_ctx(), vec![(test_key(key).into(), None)]).unwrap();
	}
	txn.set(vec![(test_key("a").into(), test_bytes("again"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("a").into(), None)]).unwrap();
	resolved_deltas(&mut txn);
	assert_eq!(txn_counters.snapshot().get_committed_calls, 1);

	let mut plain = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let plain_counters = counted(&mut plain);
	plain.set(vec![(test_key("d").into(), test_bytes("d1"))]).unwrap();
	plain.remove(&system_ctx(), vec![(test_key("a").into(), None)]).unwrap();
	resolved_deltas(&mut plain);
	assert_eq!(plain_counters.snapshot().get_committed_calls, 0);
}

#[test]
fn a_remove_rolled_back_to_a_savepoint_is_not_resolved() {
	let engine = MultiTransactionImpl::testing();
	committed_with(&engine, &[("kept", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("kept").into(), test_bytes("v2"))]).unwrap();
	let savepoint = txn.savepoint();
	txn.remove(&system_ctx(), vec![(test_key("kept").into(), None)]).unwrap();
	txn.restore_savepoint(savepoint);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "kept"), Some(test_bytes("v2")));
}

#[test]
fn a_concurrent_replace_of_a_deleted_row_fails_the_commit() {
	let engine = MultiTransactionImpl::testing();
	committed_with(&engine, &[("contested", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("contested").into(), test_bytes("v2"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("contested").into(), None)]).unwrap();
	txn.resolve_removed_after_set().unwrap();
	committed_with(&engine, &[("contested", "v3")]);
	let deltas = txn.build_deltas();

	assert!(txn.commit_pending(deltas).is_err(), "the committed read was invalidated");
}

#[test]
fn a_set_then_remove_rolled_back_to_a_savepoint_is_neither_read_nor_conflicted() {
	let engine = MultiTransactionImpl::testing();
	committed_with(&engine, &[("rolled_back", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let txn_counters = counted(&mut txn);
	let savepoint = txn.savepoint();
	txn.set(vec![(test_key("rolled_back").into(), test_bytes("v2"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("rolled_back").into(), None)]).unwrap();
	txn.restore_savepoint(savepoint);
	txn.set(vec![(test_key("other").into(), test_bytes("o1"))]).unwrap();
	committed_with(&engine, &[("rolled_back", "v3")]);

	assert!(txn.commit().is_ok(), "the rolled-back key must not take part in conflict detection");
	assert_eq!(txn_counters.snapshot().get_committed_calls, 0);
	assert_eq!(stored(&engine, "rolled_back"), Some(test_bytes("v3")));
}

fn counted(txn: &mut MultiWriteTransactionImpl) -> Counters {
	let counters = Counters::new();
	txn.counters = Some(counters.clone());
	counters
}

struct PublishedLayers(Arc<Mutex<Vec<CommitLayer>>>);

impl EventListener<PostCommitEvent> for PublishedLayers {
	fn on(&self, event: &PostCommitEvent) {
		self.0.lock().extend(event.layers().iter().cloned());
	}
}

#[test]
fn a_commit_with_one_layer_publishes_no_layers() {
	let engine = MultiTransactionImpl::testing();
	let published = Arc::new(Mutex::new(Vec::new()));
	engine.event_bus.register::<PostCommitEvent, _>(PublishedLayers(published.clone()));

	let mut commit = DeferredFlowCommitImpl::new(engine.clone(), Interceptors::new().post_commit, None).unwrap();
	commit.begin_layer(SourceVersion(10));
	commit.set(vec![(
		PartitionKey::new(ObjectId::View(ViewId(1)), Partition::from_encoded(&[1])).into(),
		test_bytes("v1"),
	)])
	.unwrap();
	commit.commit().unwrap();

	assert!(published.lock().is_empty());
}

#[test]
fn no_snapshot_reaches_a_version_before_its_publish_step_ran() {
	// The version must stay hidden until the step returns, otherwise a reader sees rows without their catalog
	// entry.
	let engine = MultiTransactionImpl::testing();
	let reader = engine.clone();
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("k").into(), test_bytes("v"))]).unwrap();

	let opened = Arc::new(Mutex::new(None));
	let seen = opened.clone();
	let committed = txn
		.commit_before_visible(move |_| {
			let query = reader.begin_query(reader.generate_transaction_id()).unwrap();
			*seen.lock() = Some(query.version());
		})
		.unwrap();

	let opened = opened.lock().take().expect("the publish step must run for a commit with writes");
	assert!(opened < committed, "a snapshot opened at {} inside the publish step of {}", opened.0, committed.0);
	let after = engine.begin_query(engine.generate_transaction_id()).unwrap();
	assert_eq!(after.version(), committed, "the commit must be visible once it returns");
}

#[test]
fn a_conflicting_commit_never_runs_its_publish_step() {
	// The step fills the catalog cache, so a refused commit must not run it or readers see a change that never
	// happened.
	let engine = MultiTransactionImpl::testing();
	committed_with(&engine, &[("contested", "v1")]);
	let mut loser = engine.begin_command(engine.generate_transaction_id()).unwrap();
	loser.set(vec![(test_key("contested").into(), test_bytes("v2"))]).unwrap();
	loser.remove(&system_ctx(), vec![(test_key("contested").into(), None)]).unwrap();
	committed_with(&engine, &[("contested", "v3")]);

	let ran = Arc::new(Mutex::new(false));
	let step = ran.clone();
	assert!(loser.commit_before_visible(move |_| *step.lock() = true).is_err(), "the commit must conflict");
	assert!(!*ran.lock(), "a refused commit ran its publish step");
}
