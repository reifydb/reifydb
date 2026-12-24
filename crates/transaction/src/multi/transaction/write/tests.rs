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
	delta::SetPre,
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
use reifydb_value::{
	util::cowvec::CowVec,
	value::{duration::Duration, partition::Partition, row_number::RowNumber},
};

use super::*;
use crate::{
	commit::DeferredFlowCommit, counting::Counters, error::TransactionError,
	interceptor::interceptors::Interceptors, multi::transaction::MultiTransaction,
};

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
	let engine = MultiTransaction::testing();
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

fn committed_with(engine: &MultiTransaction, writes: &[(&str, &str)]) {
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	for (key, bytes) in writes {
		txn.set(vec![(test_key(key).into(), test_bytes(bytes))]).unwrap();
	}
	txn.commit().unwrap();
}

fn stored(engine: &MultiTransaction, key: &str) -> Option<EncodedBytes> {
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.get(&system_ctx(), &[test_key(key).into()]).unwrap().pop().flatten().map(|found| found.bytes().clone())
}

fn resolved_deltas(txn: &mut MultiWriteTransaction) -> Vec<Delta> {
	txn.resolve_removed_after_set().unwrap();
	txn.build_deltas().iter().cloned().collect()
}

#[test]
fn a_committed_key_set_then_removed_without_a_mark_is_deleted_from_storage() {
	let engine = MultiTransaction::testing();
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
fn the_unchecked_commit_resolves_set_then_remove_the_same_way() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("committed", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("committed").into(), test_bytes("v2"))]).unwrap();
	txn.remove(&system_ctx(), vec![(test_key("committed").into(), None)]).unwrap();
	txn.commit_unchecked().unwrap();

	assert_eq!(stored(&engine, "committed"), None);
}

#[test]
fn set_then_remove_publishes_one_remove_with_the_committed_pre_image() {
	let engine = MultiTransaction::testing();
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
	let engine = MultiTransaction::testing();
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
fn an_unchecked_commit_reads_a_tagged_set_then_remove_instead_of_trusting_the_tag() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("tagged", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let txn_counters = counted(&mut txn);
	txn.set_with_pre(vec![(test_key("tagged").into(), test_bytes("v2"), SetPre::Present(test_bytes("v1")))])
		.unwrap();
	txn.remove(&system_ctx(), vec![(test_key("tagged").into(), None)]).unwrap();
	txn.commit_unchecked().unwrap();

	assert_eq!(txn_counters.snapshot().get_committed_calls, 1);
}

#[test]
fn every_set_then_remove_of_a_commit_is_resolved_by_one_read() {
	let engine = MultiTransaction::testing();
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
	let engine = MultiTransaction::testing();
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
	let engine = MultiTransaction::testing();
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
	let engine = MultiTransaction::testing();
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

fn counted(txn: &mut MultiWriteTransaction) -> Counters {
	let counters = Counters::new();
	txn.counters = Some(counters.clone());
	counters
}

fn unchecked_with(engine: &MultiTransaction, writes: &[(&str, &str)]) {
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	for (key, bytes) in writes {
		txn.set(vec![(test_key(key).into(), test_bytes(bytes))]).unwrap();
	}
	txn.commit_unchecked().unwrap();
}

fn appended(bytes: &EncodedBytes, tag: &str) -> EncodedBytes {
	let mut out = bytes.to_vec();
	out.extend_from_slice(tag.as_bytes());
	EncodedBytes(CowVec::new(out))
}

fn appending(tag: &'static str) -> Rebase {
	Arc::new(move |bytes: &EncodedBytes| Ok(appended(bytes, tag)))
}

#[test]
fn a_rebased_write_is_replayed_on_what_an_unchecked_commit_left() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+d"), appending("+d"))]).unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(appended(&test_bytes("v2"), "+d")));
}

#[test]
fn a_rebased_write_nobody_raced_commits_once_as_written() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let written = appended(&test_bytes("v1"), "+d");
	txn.set_rebased(vec![(test_key("meta").into(), written.clone(), appending("+d"))]).unwrap();
	let deltas = txn.prepare_commit().unwrap();
	let (_, _, _, published) = txn.commit_pending(deltas).unwrap();

	assert_eq!(
		published.iter().cloned().collect::<Vec<_>>(),
		vec![Delta::Set {
			key: test_key("meta").into(),
			bytes: written,
			pre: SetPre::Present(test_bytes("v1")),
		}]
	);
}

#[test]
fn rebased_writes_to_one_key_replay_in_order() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let first = appended(&test_bytes("v1"), "+a");
	txn.set_rebased(vec![(test_key("meta").into(), first.clone(), appending("+a"))]).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&first, "+b"), appending("+b"))]).unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(appended(&appended(&test_bytes("v2"), "+a"), "+b")));
}

#[test]
fn every_key_of_one_rebased_batch_is_replayed() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("left", "l1"), ("right", "r1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set_rebased(vec![
		(test_key("left").into(), appended(&test_bytes("l1"), "+a"), appending("+a")),
		(test_key("right").into(), appended(&test_bytes("r1"), "+b"), appending("+b")),
	])
	.unwrap();
	unchecked_with(&engine, &[("left", "l2"), ("right", "r2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "left"), Some(appended(&test_bytes("l2"), "+a")));
	assert_eq!(stored(&engine, "right"), Some(appended(&test_bytes("r2"), "+b")));
}

#[test]
fn one_key_twice_in_a_rebased_batch_replays_both_in_order() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let first = appended(&test_bytes("v1"), "+a");
	txn.set_rebased(vec![
		(test_key("meta").into(), first.clone(), appending("+a")),
		(test_key("meta").into(), appended(&first, "+b"), appending("+b")),
	])
	.unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(appended(&appended(&test_bytes("v2"), "+a"), "+b")));
}

#[test]
fn a_plain_write_after_a_rebased_one_commits_as_written() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+d"), appending("+d"))]).unwrap();
	txn.set(vec![(test_key("meta").into(), test_bytes("plain"))]).unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(test_bytes("plain")));
}

#[test]
fn a_rebased_write_over_an_earlier_plain_write_commits_as_written() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("meta").into(), test_bytes("plain"))]).unwrap();
	let written = appended(&test_bytes("plain"), "+d");
	txn.set_rebased(vec![(test_key("meta").into(), written.clone(), appending("+d"))]).unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(written));
}

#[test]
fn a_plain_write_between_rebased_ones_stops_the_replay() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+a"), appending("+a"))]).unwrap();
	txn.set(vec![(test_key("meta").into(), test_bytes("plain"))]).unwrap();
	let written = appended(&test_bytes("plain"), "+b");
	txn.set_rebased(vec![(test_key("meta").into(), written.clone(), appending("+b"))]).unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(written));
}

#[test]
fn a_plain_write_restoring_earlier_bytes_does_not_revive_a_stopped_replay() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let first = appended(&test_bytes("v1"), "+a");
	txn.set_rebased(vec![(test_key("meta").into(), first.clone(), appending("+a"))]).unwrap();
	txn.set(vec![(test_key("meta").into(), test_bytes("plain"))]).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("plain"), "+b"), appending("+b"))])
		.unwrap();
	txn.set(vec![(test_key("meta").into(), first.clone())]).unwrap();
	let written = appended(&first, "+c");
	txn.set_rebased(vec![(test_key("meta").into(), written.clone(), appending("+c"))]).unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(written));
}

#[test]
fn a_rebased_write_rolled_back_to_a_savepoint_is_not_replayed() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let first = appended(&test_bytes("v1"), "+a");
	txn.set_rebased(vec![(test_key("meta").into(), first.clone(), appending("+a"))]).unwrap();
	let savepoint = txn.savepoint();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&first, "+b"), appending("+b"))]).unwrap();
	txn.restore_savepoint(savepoint);
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(appended(&test_bytes("v2"), "+a")));
}

#[test]
fn a_rebased_write_of_a_key_no_commit_holds_commits_as_written() {
	let engine = MultiTransaction::testing();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let written = appended(&test_bytes("fresh"), "+d");
	txn.set_rebased(vec![(test_key("meta").into(), written.clone(), appending("+d"))]).unwrap();
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(written));
}

#[test]
fn an_unchecked_commit_landing_after_the_commit_is_prepared_is_still_replayed_on() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+d"), appending("+d"))]).unwrap();
	let deltas = txn.prepare_commit().unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit_prepared(deltas, |_| {}).unwrap();

	assert_eq!(stored(&engine, "meta"), Some(appended(&test_bytes("v2"), "+d")));
}

#[test]
fn the_published_change_carries_the_bytes_replayed_under_the_commit() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+d"), appending("+d"))]).unwrap();
	let deltas = txn.prepare_commit().unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	let (_, _, _, published) = txn.commit_pending(deltas).unwrap();

	assert_eq!(
		published.iter().cloned().collect::<Vec<_>>(),
		vec![Delta::Set {
			key: test_key("meta").into(),
			bytes: appended(&test_bytes("v2"), "+d"),
			pre: SetPre::Present(test_bytes("v2")),
		}]
	);
}

struct Published(Arc<Mutex<Vec<Delta>>>);

impl EventListener<PostCommitEvent> for Published {
	fn on(&self, event: &PostCommitEvent) {
		self.0.lock().extend(event.deltas().iter().cloned());
	}
}

#[test]
fn a_committed_rebased_write_publishes_what_it_installed() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+d"), appending("+d"))]).unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	let published = Arc::new(Mutex::new(Vec::new()));
	engine.event_bus.register::<PostCommitEvent, _>(Published(published.clone()));
	txn.commit().unwrap();

	assert_eq!(
		*published.lock(),
		vec![Delta::Set {
			key: test_key("meta").into(),
			bytes: appended(&test_bytes("v2"), "+d"),
			pre: SetPre::Present(test_bytes("v2")),
		}]
	);
}

struct PublishedLayers(Arc<Mutex<Vec<CommitLayer>>>);

impl EventListener<PostCommitEvent> for PublishedLayers {
	fn on(&self, event: &PostCommitEvent) {
		self.0.lock().extend(event.layers().iter().cloned());
	}
}

#[test]
fn a_commit_with_one_layer_publishes_no_layers() {
	let engine = MultiTransaction::testing();
	let published = Arc::new(Mutex::new(Vec::new()));
	engine.event_bus.register::<PostCommitEvent, _>(PublishedLayers(published.clone()));

	let mut commit = DeferredFlowCommit::new(engine.clone(), Interceptors::new().post_commit, None).unwrap();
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
fn a_replay_rewrites_only_its_own_key() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(test_key("other").into(), test_bytes("o1"))]).unwrap();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+d"), appending("+d"))]).unwrap();
	unchecked_with(&engine, &[("meta", "v2")]);
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "other"), Some(test_bytes("o1")));
	assert_eq!(stored(&engine, "meta"), Some(appended(&test_bytes("v2"), "+d")));
}

#[test]
fn a_checked_commit_after_the_read_still_conflicts_a_rebased_write() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.get(&system_ctx(), &[test_key("meta").into()]).unwrap().pop().flatten();
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+d"), appending("+d"))]).unwrap();
	committed_with(&engine, &[("meta", "v2")]);

	assert!(txn.commit().is_err(), "the checked write after the read must conflict");
	assert_eq!(stored(&engine, "meta"), Some(test_bytes("v2")));
}

#[test]
fn a_conflicting_commit_reports_the_conflict_before_running_its_replay() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.get(&system_ctx(), &[test_key("meta").into()]).unwrap().pop().flatten();
	let failing: Rebase = Arc::new(|_: &EncodedBytes| Err(TransactionError::RolledBack.into()));
	txn.set_rebased(vec![(test_key("meta").into(), appended(&test_bytes("v1"), "+d"), failing)]).unwrap();
	committed_with(&engine, &[("meta", "v2")]);

	assert_eq!(txn.commit().unwrap_err().0.code, "TXN_001");
}

#[test]
fn a_replay_that_reproduces_the_written_bytes_leaves_the_deltas_untouched() {
	let engine = MultiTransaction::testing();
	committed_with(&engine, &[("meta", "v1")]);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let written = appended(&test_bytes("v1"), "+d");
	txn.set_rebased(vec![(test_key("meta").into(), written.clone(), appending("+d"))]).unwrap();
	let deltas = txn.prepare_commit().unwrap();
	let input = deltas.as_slice().as_ptr();
	let (_, _, _, published) = txn.commit_pending(deltas).unwrap();

	assert_eq!(published.as_slice().as_ptr(), input);
	let Delta::Set {
		bytes,
		..
	} = &published.as_slice()[0]
	else {
		panic!("the rebased key must publish a set");
	};
	assert_eq!(bytes.as_slice().as_ptr(), written.as_slice().as_ptr());
}

#[test]
fn no_snapshot_reaches_a_version_before_its_publish_step_ran() {
	// The version must stay hidden until the step returns, otherwise a reader sees rows without their catalog
	// entry.
	let engine = MultiTransaction::testing();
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
	let engine = MultiTransaction::testing();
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
