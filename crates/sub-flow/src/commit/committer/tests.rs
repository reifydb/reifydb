// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	ops::RangeInclusive,
	slice::from_ref,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
		mpsc,
	},
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_core::{
	interface::{
		commit::CommitEntry,
		operator::OperatorStateWrite,
		store::{WalFloorCheckpoint, WalkStep},
	},
	wal::{CommitRecord, WalRecord, lsn::Lsn, sync::WalMode},
};
use reifydb_model::{
	actors::pending::PendingQueueItem,
	commit::position::ReaderPosition,
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::catalog::{flow::OperatorId, id::object::ViewId, object::ObjectId, storage::StorageId},
	internal_error,
	key::{
		any::TaggedKey,
		operator::state::{GroupStateKey, OperatorStateKey, group::GroupId, range::unmanaged_key},
		partition::PartitionKey,
		row::RowKey,
		series::SeriesRowKey,
		tag::KeyTag,
	},
};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{RuntimeContext, transaction::TransactionContext},
	sync::mutex::Mutex,
};
use reifydb_store_api::operator::{error::StoreOperatorError, types::OperatorWrite};
use reifydb_store_multi::testing::MultiStoreHooks;
use reifydb_store_operator::{
	config::OperatorPersistentConfig,
	persistent::{PersistentTier, testing::PersistentHooks},
};
use reifydb_testing::{engine::TestEngine, prelude::*};
use reifydb_transaction_api::{queue::scheduling::counters::queue_partition_counters, transaction::Transaction};
use reifydb_transaction_impl::{multi::transaction::api::MultiStorage, wal::CommitWalImpl};
use reifydb_value::{
	byte_size::ByteSize,
	util::{cowvec::CowVec, hash::Hash128},
	value::{identity::IdentityId, partition::Partition, row_number::RowNumber},
};

use super::*;
use crate::commit::{
	committer::pending::apply_pending_writes,
	tests::{buffered_store, next_lsn},
};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn checkpoint_at(version: u64) -> FlowCheckpoint {
	FlowCheckpoint {
		version: CommitVersion(version),
		lsn: Lsn::new(version + 1_000),
		head: None,
	}
}

struct SliceReplies {
	results: Mutex<Vec<(usize, Result<CommitVersion, ValueError>)>>,
	remaining: AtomicUsize,
}

impl SliceReplies {
	fn new(expected: usize) -> Arc<Self> {
		Arc::new(Self {
			results: Mutex::new(Vec::new()),
			remaining: AtomicUsize::new(expected),
		})
	}

	fn reply(self: &Arc<Self>, index: usize) -> SliceCommitReply {
		let replies = Arc::clone(self);
		Box::new(move |result| {
			replies.results.lock().push((index, result));
			replies.remaining.fetch_sub(1, Ordering::SeqCst);
		})
	}

	fn wait(&self, system: &ActorSystem) {
		system.await_until("every slice must reply", || {
			(self.remaining.load(Ordering::SeqCst) == 0).then_some(())
		});
	}

	fn versions(&self) -> Vec<(usize, CommitVersion)> {
		self.results.lock().iter().map(|(i, r)| (*i, *r.as_ref().expect("expected committed slice"))).collect()
	}
}

struct FailFirstQueueRead {
	reads: AtomicUsize,
}

impl MultiStoreHooks for FailFirstQueueRead {
	fn before_get(&self, keys: &[EncodedKey], _version: CommitVersion) -> Result<(), ValueError> {
		if !keys.iter().any(|key| KeyTag::of(key) == Some(KeyTag::Queue)) {
			return Ok(());
		}
		if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
			return Err(internal_error!("the batch commit fails once"));
		}
		Ok(())
	}
}

struct BlockFirstRead {
	key: EncodedKey,
	gate: Mutex<Option<mpsc::Receiver<()>>>,
}

impl MultiStoreHooks for BlockFirstRead {
	fn before_get(&self, keys: &[EncodedKey], _version: CommitVersion) -> Result<(), ValueError> {
		if !keys.contains(&self.key) {
			return Ok(());
		}
		let first = self.gate.lock().take();
		if let Some(gate) = first {
			gate.recv().expect("the test must release the first commit");
		}
		Ok(())
	}
}

struct CountingReads {
	keys: BTreeSet<EncodedKey>,
	reads: AtomicUsize,
}

impl MultiStoreHooks for CountingReads {
	fn before_get(&self, keys: &[EncodedKey], _version: CommitVersion) -> Result<(), ValueError> {
		if keys.iter().any(|key| self.keys.contains(key)) {
			self.reads.fetch_add(1, Ordering::SeqCst);
		}
		Ok(())
	}
}

struct RecordedReads {
	calls: Mutex<Vec<(Vec<EncodedKey>, CommitVersion)>>,
}

impl MultiStoreHooks for RecordedReads {
	fn before_get(&self, keys: &[EncodedKey], version: CommitVersion) -> Result<(), ValueError> {
		self.calls.lock().push((keys.to_vec(), version));
		Ok(())
	}
}

fn view_partition(n: u64) -> EncodedKey {
	PartitionKey::encoded(ObjectId::View(ViewId(1)), Partition::from_encoded(&u128::to_be_bytes(u128::from(n))))
}

fn tick_of(pending: Pending, reply: TickCommitReply) -> CommitterMessage {
	CommitterMessage::Tick {
		flow_id: FlowId(1),
		members: Vec::new(),
		source: SourceVersion(1),
		pending,
		owned_queues: Arc::default(),
		reply,
	}
}

fn counting_reads(engine: &StandardEngine, keys: &[EncodedKey]) -> Arc<CountingReads> {
	let hook = Arc::new(CountingReads {
		keys: keys.iter().cloned().collect(),
		reads: AtomicUsize::new(0),
	});
	engine.multi().store().set_testing_hooks(hook.clone());
	hook
}

fn send_tick(te: &TestEngine, handle: &CommitterHandle, pending: Pending) -> Result<CommitVersion, ValueError> {
	let (done, finished) = mpsc::channel();
	let reply: TickCommitReply = Box::new(move |result| done.send(result).expect("the test waits for the tick"));
	assert!(handle.actor_ref().send(tick_of(pending, reply)).is_ok(), "send tick");
	te.actor_system().await_message(&finished, "the tick must reply")
}

fn synthetic_key(index: u64) -> EncodedKey {
	PartitionKey::new(ObjectId::View(ViewId(1)), Partition::from_encoded(&u128::to_be_bytes(u128::from(index))))
		.encode()
}

fn synthetic_slice(index: u64) -> FlowSlice {
	let mut combined = Pending::new();
	combined.insert(vec![synthetic_key(index)], vec![EncodedBytes(CowVec::new(vec![index as u8; 4]))]);
	let mut slice = FlowSlice::empty();
	slice.combined = combined;
	slice.checkpoints = vec![(FlowId(index), checkpoint_at(100 + index))];
	slice
}

fn build_committer_actor(engine: &StandardEngine) -> (CommitterHandle, Committer) {
	let tracker = FlowPositionTracker::new();
	let committer = Committer::new(
		engine.clone(),
		tracker.clone(),
		FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new()),
		engine.operator_state(),
	);
	let handle = engine.spawner().spawn_flow("commit-test-committer", CommitterActor::new(committer.clone()));
	(handle, committer)
}

fn send_slices(handle: &CommitterHandle, replies: &Arc<SliceReplies>, count: usize) {
	for i in 0..count {
		let sent = handle
			.actor_ref()
			.send(CommitterMessage::Slice {
				slice: synthetic_slice(i as u64 + 1),
				reply: replies.reply(i),
			})
			.is_ok();
		assert!(sent, "send slice");
	}
}

#[test]
fn each_slice_commits_in_its_own_version() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer) = build_committer_actor(&engine);

	let replies = SliceReplies::new(2);
	send_slices(&handle, &replies, 2);
	replies.wait(&te.actor_system());

	let mut versions: Vec<CommitVersion> = replies.versions().iter().map(|(_, v)| *v).collect();
	versions.sort();
	assert_eq!(versions.len(), 2);
	assert!(versions[0] < versions[1], "passthrough mode must commit each slice in its own version: {versions:?}");

	let tracked = committer.flow_tracker.all();
	for i in 1..=2u64 {
		assert_eq!(tracked.get(&FlowId(i)).copied(), Some(CommitVersion(100 + i)));
	}
}

#[test]
fn a_committed_slice_writes_its_checkpoint_to_the_operator_store() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer) = build_committer_actor(&engine);

	let replies = SliceReplies::new(2);
	send_slices(&handle, &replies, 2);
	replies.wait(&te.actor_system());

	for flow in 1..=2u64 {
		assert_eq!(
			committer.operators.checkpoint_get(FlowId(flow)).unwrap(),
			Some(checkpoint_at(100 + flow)),
			"the checkpoint must instead land in the operator store, where the flush writes it in \
			 the same transaction as the state it belongs to"
		);
	}
}

fn queue_engine() -> (TestEngine, StandardEngine, QueueId) {
	let te = TestEngine::builder().with_commit_queue().build();
	te.admin("CREATE NAMESPACE test");
	te.admin("CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }");
	let engine = te.inner().clone();
	let catalog = engine.catalog();
	let mut query = engine.begin_query(IdentityId::system()).unwrap();
	let mut txn = Transaction::Query(&mut query);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	let queue = catalog.find_queue_by_name(&mut txn, namespace.id(), "jobs").unwrap().unwrap().id;
	drop(txn);
	(te, engine, queue)
}

fn queue_items(queue: QueueId, rows: RangeInclusive<u64>) -> Vec<PendingQueueItem> {
	rows.map(|row| PendingQueueItem {
		queue,
		partition: Partition::from_encoded(&[7]),
		key_hash: None,
		row_number: RowNumber(row),
		encoded: EncodedBytes(CowVec::new(vec![1])),
	})
	.collect()
}

fn depth(engine: &StandardEngine, queue: QueueId) -> Vec<(Partition, u64)> {
	queue_partition_counters(&system_ctx(), engine.single(), queue)
		.unwrap()
		.into_iter()
		.map(|(partition, counters)| (partition, counters.depth))
		.collect()
}

#[test]
fn a_committed_slice_admits_its_queue_items_through_the_plain_queue_interceptor() {
	let (te, engine, queue) = queue_engine();
	let (handle, _committer) = build_committer_actor(&engine);

	let mut slice = synthetic_slice(1);
	slice.combined.admit_queue_items(queue_items(queue, 1..=2));
	let replies = SliceReplies::new(1);
	let sent = handle
		.actor_ref()
		.send(CommitterMessage::Slice {
			slice,
			reply: replies.reply(0),
		})
		.is_ok();
	assert!(sent, "send slice");
	replies.wait(&te.actor_system());

	assert_eq!(depth(&engine, queue), vec![(Partition::from_encoded(&[7]), 2)]);
}

#[test]
fn a_committed_tick_admits_its_queue_items_too() {
	let (te, engine, queue) = queue_engine();
	let (handle, _committer) = build_committer_actor(&engine);

	let mut pending = Pending::new();
	pending.insert(vec![synthetic_key(2)], vec![EncodedBytes(CowVec::new(vec![2u8; 4]))]);
	pending.admit_queue_items(queue_items(queue, 1..=3));
	let (done, finished) = mpsc::channel();
	assert!(handle
		.actor_ref()
		.send(CommitterMessage::Tick {
			flow_id: FlowId(1),
			members: Vec::new(),
			source: SourceVersion(1),
			pending,
			owned_queues: Arc::default(),
			reply: Box::new(move |result| done.send(result).expect("the test waits for the tick")),
		})
		.is_ok());
	te.actor_system().await_message(&finished, "the tick must reply").expect("the tick commits");

	assert_eq!(depth(&engine, queue), vec![(Partition::from_encoded(&[7]), 3)]);
}

#[test]
fn a_slice_carrying_its_owned_queue_commits_a_row_of_that_queue() {
	let (te, engine, queue) = queue_engine();
	let (handle, _committer) = build_committer_actor(&engine);

	let mut slice = synthetic_slice(1);
	slice.combined
		.insert(vec![RowKey::new(queue, RowNumber(1)).encode()], vec![EncodedBytes(CowVec::new(vec![1]))]);
	slice.owned_queues = Arc::new(BTreeSet::from([queue]));
	let replies = SliceReplies::new(1);
	let sent = handle
		.actor_ref()
		.send(CommitterMessage::Slice {
			slice,
			reply: replies.reply(0),
		})
		.is_ok();
	assert!(sent, "send slice");
	replies.wait(&te.actor_system());

	assert!(replies.versions()[0].1 > CommitVersion(0), "the slice with its own queue row must commit");
}

#[test]
fn a_tick_carrying_its_owned_queue_commits_a_row_of_that_queue() {
	let (te, engine, queue) = queue_engine();
	let (handle, _committer) = build_committer_actor(&engine);

	let mut pending = Pending::new();
	pending.insert(vec![RowKey::new(queue, RowNumber(1)).encode()], vec![EncodedBytes(CowVec::new(vec![1]))]);
	let (done, finished) = mpsc::channel();
	assert!(handle
		.actor_ref()
		.send(CommitterMessage::Tick {
			flow_id: FlowId(1),
			members: Vec::new(),
			source: SourceVersion(1),
			pending,
			owned_queues: Arc::new(BTreeSet::from([queue])),
			reply: Box::new(move |result| done.send(result).expect("the test waits for the tick")),
		})
		.is_ok());

	te.actor_system()
		.await_message(&finished, "the tick must reply")
		.expect("the tick with its own queue row must commit");
}

#[test]
fn a_retried_slice_admits_its_queue_items_exactly_once() {
	let (te, engine, queue) = queue_engine();
	let attempts = Arc::new(FailFirstQueueRead {
		reads: AtomicUsize::new(0),
	});
	engine.multi().store().set_testing_hooks(attempts.clone());
	let (_handle, committer) = build_committer_actor(&engine);

	let mut first = synthetic_slice(1);
	first.combined.admit_queue_items(queue_items(queue, 1..=1));
	let mut second = synthetic_slice(2);
	second.combined.admit_queue_items(queue_items(queue, 2..=2));
	let replies = SliceReplies::new(2);
	committer.commit_slices(
		"retry-test",
		Arc::new(vec![first, second]),
		vec![(0, replies.reply(0)), (1, replies.reply(1))],
	);
	replies.wait(&te.actor_system());

	assert_eq!(replies.versions().len(), 2, "both slices must land through their retries");
	assert_eq!(attempts.reads.load(Ordering::SeqCst), 3, "one failed batch, then one retry per slice");
	assert_eq!(depth(&engine, queue), vec![(Partition::from_encoded(&[7]), 2)]);
}

#[test]
fn a_retried_slice_keeps_its_owned_queue() {
	let (te, engine, queue) = queue_engine();
	let attempts = Arc::new(FailFirstQueueRead {
		reads: AtomicUsize::new(0),
	});
	engine.multi().store().set_testing_hooks(attempts.clone());
	let (_handle, committer) = build_committer_actor(&engine);

	let owned = Arc::new(BTreeSet::from([queue]));
	let mut first = synthetic_slice(1);
	first.combined
		.insert(vec![RowKey::new(queue, RowNumber(1)).encode()], vec![EncodedBytes(CowVec::new(vec![1]))]);
	first.combined.admit_queue_items(queue_items(queue, 1..=1));
	first.owned_queues = Arc::clone(&owned);
	let mut second = synthetic_slice(2);
	second.combined
		.insert(vec![RowKey::new(queue, RowNumber(2)).encode()], vec![EncodedBytes(CowVec::new(vec![1]))]);
	second.combined.admit_queue_items(queue_items(queue, 2..=2));
	second.owned_queues = owned;
	let replies = SliceReplies::new(2);
	committer.commit_slices(
		"retry-owned-test",
		Arc::new(vec![first, second]),
		vec![(0, replies.reply(0)), (1, replies.reply(1))],
	);
	replies.wait(&te.actor_system());

	assert_eq!(attempts.reads.load(Ordering::SeqCst), 3, "one failed batch, then one retry per slice");
	let versions = replies.versions();
	assert_eq!(versions.len(), 2, "both retried slices must land");
	assert!(
		versions.iter().all(|(_, version)| *version > CommitVersion(0)),
		"each retried slice with its own queue row must commit"
	);
}

#[test]
fn a_slice_committing_after_its_queue_was_dropped_leaves_nothing_behind() {
	let (te, engine, queue) = queue_engine();
	te.admin("DROP QUEUE test::jobs");
	let (handle, _committer) = build_committer_actor(&engine);

	let mut slice = synthetic_slice(1);
	let row = RowKey::new(queue, RowNumber(1));
	let partition = PartitionKey::new(ObjectId::Queue(queue), Partition::from_encoded(&[7]));
	slice.combined.insert(
		vec![row.encode(), partition.encode()],
		vec![EncodedBytes(CowVec::new(vec![1])), EncodedBytes(CowVec::new(vec![1]))],
	);
	slice.combined.admit_queue_items(queue_items(queue, 1..=1));
	let replies = SliceReplies::new(1);
	let sent = handle
		.actor_ref()
		.send(CommitterMessage::Slice {
			slice,
			reply: replies.reply(0),
		})
		.is_ok();
	assert!(sent, "send slice");
	replies.wait(&te.actor_system());
	assert_eq!(replies.versions().len(), 1, "the rest of the slice still commits");

	assert!(depth(&engine, queue).is_empty(), "no scheduling state may outlive the queue");
	let mut query = engine.begin_query(IdentityId::system()).unwrap();
	let mut txn = Transaction::Query(&mut query);
	assert!(
		txn.get(&[row.clone().into(), partition.clone().into()]).unwrap().iter().all(Option::is_none),
		"no row or partition entry may outlive the queue"
	);
	let other = TaggedKey::decode(&synthetic_key(1)).expect("the synthetic key decodes");
	assert!(txn.get(&[other]).unwrap()[0].is_some(), "the slice's other writes must still land");
}

fn held_rows(store: &OperatorStore) -> usize {
	store.stored_operators()
		.unwrap()
		.into_iter()
		.map(|operator| {
			store.walk(OperatorStateKey::node_range(operator), WalkStep::of(64)).map(Result::unwrap).count()
		})
		.sum()
}

fn state_inner(suffix: &[u8]) -> GroupStateKey {
	unmanaged_key(suffix).expect("a fixture name must fit the keyspace's id width").into()
}

fn state_slice(entries: &[(OperatorId, &GroupStateKey, u8)]) -> FlowSlice {
	let mut combined = Pending::new();
	for (operator, inner, tag) in entries {
		let (group, keyspace, suffix) = OperatorStateKey::decode_inner(inner.as_slice())
			.expect("test fixture group-state key must decode");
		let key = OperatorStateKey::encoded(*operator, group, keyspace, suffix);
		combined.classify(key.clone(), false);
		combined.insert(vec![key], vec![EncodedPodRow::new(&[*tag; 4]).into_bytes()]);
	}
	let mut slice = FlowSlice::empty();
	slice.combined = combined;
	slice.checkpoints = vec![(FlowId(1), checkpoint_at(10))];
	slice
}

#[test]
fn a_failed_commit_leaves_the_operator_state_untouched() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer) = build_committer_actor(&engine);
	engine.multi().stop_commits().expect("the commit stop must take");
	let store = committer.operators.clone();

	let operator = OperatorId(9);
	let inner = state_inner(b"k");
	let slice = state_slice(&[(operator, &inner, 7)]);

	let replies = SliceReplies::new(1);
	assert!(handle
		.actor_ref()
		.send(CommitterMessage::Slice {
			slice,
			reply: replies.reply(0),
		})
		.is_ok());
	replies.wait(&te.actor_system());

	{
		let results = replies.results.lock();
		assert!(results[0].1.is_err(), "a commit that cannot begin must fail the slice commit");
	}
	assert_eq!(
		store.state_get(operator, &[GroupStateKey::bound_unchecked(EncodedKey::new(inner.as_slice()))])
			.unwrap()
			.pop()
			.flatten(),
		None,
		"a failed commit must not leak its operator-state writes into the store"
	);
	assert_eq!(held_rows(&store), 0, "the operator state store must be left without a single row");
}

#[test]
fn operator_state_becomes_visible_only_with_the_commit() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer) = build_committer_actor(&engine);
	let store = committer.operators.clone();

	let op_a = OperatorId(3);
	let op_b = OperatorId(4);
	let inner_a = state_inner(b"a");
	let inner_b = state_inner(b"b");
	let slice = state_slice(&[(op_a, &inner_a, 1), (op_b, &inner_b, 2)]);

	assert_eq!(
		held_rows(&store),
		0,
		"precondition: the store must be empty before the slice is submitted, or the post-commit read proves nothing"
	);

	let replies = SliceReplies::new(1);
	assert!(handle
		.actor_ref()
		.send(CommitterMessage::Slice {
			slice,
			reply: replies.reply(0),
		})
		.is_ok());

	replies.wait(&te.actor_system());
	assert_ne!(
		replies.versions()[0].1,
		CommitVersion(0),
		"a slice with only operator state still commits a record (OP4)"
	);

	assert_eq!(
		store.state_get(op_a, &[GroupStateKey::bound_unchecked(EncodedKey::new(inner_a.as_slice()))])
			.unwrap()
			.pop()
			.flatten(),
		Some(EncodedPodRow::new(&[1; 4])),
		"the committed slice's state must be readable from the store"
	);
	assert_eq!(
		store.state_get(op_b, &[GroupStateKey::bound_unchecked(EncodedKey::new(inner_b.as_slice()))])
			.unwrap()
			.pop()
			.flatten(),
		Some(EncodedPodRow::new(&[2; 4]))
	);
}

fn gated_committer_actor(engine: &StandardEngine) -> (CommitterHandle, Committer, mpsc::Sender<()>) {
	let (release, gate) = mpsc::channel::<()>();
	engine.multi().store().set_testing_hooks(Arc::new(BlockFirstRead {
		key: synthetic_key(9),
		gate: Mutex::new(Some(gate)),
	}));
	let (handle, committer) = build_committer_actor(engine);
	(handle, committer, release)
}

fn send_slice(handle: &CommitterHandle, slice: FlowSlice, reply: SliceCommitReply) {
	let sent = handle
		.actor_ref()
		.send(CommitterMessage::Slice {
			slice,
			reply,
		})
		.is_ok();
	assert!(sent, "send slice");
}

fn sourced_slice(index: u64, source: u64) -> FlowSlice {
	let mut slice = synthetic_slice(index);
	slice.source = Some(SourceVersion(source));
	slice
}

#[test]
fn slices_of_one_source_queued_together_commit_in_one_version() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer, release) = gated_committer_actor(&engine);

	let replies = SliceReplies::new(4);
	send_slice(&handle, synthetic_slice(9), replies.reply(0));
	send_slice(&handle, sourced_slice(1, 7), replies.reply(1));
	send_slice(&handle, sourced_slice(2, 7), replies.reply(2));
	send_slice(&handle, sourced_slice(3, 7), replies.reply(3));
	release.send(()).expect("release the first commit");
	replies.wait(&te.actor_system());

	let versions: BTreeMap<usize, CommitVersion> = replies.versions().into_iter().collect();
	assert!(versions[&0] < versions[&1], "the gate slice must commit on its own first: {versions:?}");
	assert_eq!(versions[&1], versions[&2], "slices of one source must share a version: {versions:?}");
	assert_eq!(versions[&1], versions[&3], "slices of one source must share a version: {versions:?}");

	let tracked = committer.flow_tracker.all();
	for i in 1..=3u64 {
		assert_eq!(
			tracked.get(&FlowId(i)).copied(),
			Some(CommitVersion(100 + i)),
			"every slice in the group must still advance its own flow"
		);
	}

	let mut query = engine.begin_query(IdentityId::system()).expect("begin query");
	for i in 1..=3u64 {
		let key = TaggedKey::decode(&synthetic_key(i)).expect("the fixture key must decode");
		assert!(
			Transaction::Query(&mut query)
				.get(&[key.clone()])
				.map(|mut found| found.pop().flatten())
				.expect("read grouped write")
				.is_some(),
			"every slice in the group must land its writes, not only the first"
		);
	}
}

#[test]
fn a_group_queued_after_a_flush_still_commits() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer) = build_committer_actor(&engine);

	for (round, source) in [(1u64, 7u64), (2, 8), (3, 8)] {
		let replies = SliceReplies::new(1);
		send_slice(&handle, sourced_slice(round, source), replies.reply(0));
		replies.wait(&te.actor_system());
		assert!(replies.versions()[0].1 > CommitVersion(0), "round {round} must commit its write");
	}
	assert_eq!(committer.flow_tracker.all().get(&FlowId(3)).copied(), Some(CommitVersion(103)));
}

#[test]
fn slices_of_different_sources_never_share_a_version() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, _committer, release) = gated_committer_actor(&engine);

	let replies = SliceReplies::new(4);
	send_slice(&handle, synthetic_slice(9), replies.reply(0));
	send_slice(&handle, sourced_slice(1, 7), replies.reply(1));
	send_slice(&handle, sourced_slice(2, 8), replies.reply(2));
	send_slice(&handle, sourced_slice(3, 7), replies.reply(3));
	release.send(()).expect("release the first commit");
	replies.wait(&te.actor_system());

	let versions: BTreeMap<usize, CommitVersion> = replies.versions().into_iter().collect();
	assert_eq!(versions[&1], versions[&3], "slices of source 7 must still group around source 8: {versions:?}");
	assert_ne!(versions[&1], versions[&2], "source 8 must not join the source 7 commit: {versions:?}");
}

#[test]
fn a_checkpoint_delete_commits_after_the_slices_queued_before_it() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer, release) = gated_committer_actor(&engine);

	let mut delete = FlowSlice::empty();
	delete.checkpoint_deletes.push(FlowId(1));

	let replies = SliceReplies::new(3);
	send_slice(&handle, synthetic_slice(9), replies.reply(0));
	send_slice(&handle, sourced_slice(1, 7), replies.reply(1));
	send_slice(&handle, delete, replies.reply(2));
	release.send(()).expect("release the first commit");
	replies.wait(&te.actor_system());
	replies.versions();

	assert_eq!(
		committer.flow_tracker.all().get(&FlowId(1)).copied(),
		None,
		"the deleted flow must not come back in the tracker"
	);
	assert_eq!(
		committer.operators.checkpoint_get(FlowId(1)).unwrap(),
		None,
		"the deleted flow must not come back in the operator store"
	);
}

#[test]
fn a_slice_that_cannot_commit_fails_alone_and_its_group_still_commits() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer, release) = gated_committer_actor(&engine);

	let mut bad = sourced_slice(2, 7);
	bad.combined.insert(vec![EncodedKey::new([])], vec![EncodedBytes(CowVec::new(vec![1u8; 4]))]);

	let replies = SliceReplies::new(4);
	send_slice(&handle, synthetic_slice(9), replies.reply(0));
	send_slice(&handle, sourced_slice(1, 7), replies.reply(1));
	send_slice(&handle, bad, replies.reply(2));
	send_slice(&handle, sourced_slice(3, 7), replies.reply(3));
	release.send(()).expect("release the first commit");
	replies.wait(&te.actor_system());

	{
		let results = replies.results.lock();
		let result = |index: usize| &results.iter().find(|(i, _)| *i == index).expect("reply").1;
		assert!(result(2).is_err(), "the slice with an undecodable key must fail");
		for healthy in [1, 3] {
			assert!(
				matches!(result(healthy), Ok(version) if *version > CommitVersion(0)),
				"a healthy slice grouped with a bad one must still commit"
			);
		}
	}

	let tracked = committer.flow_tracker.all();
	assert_eq!(tracked.get(&FlowId(1)).copied(), Some(CommitVersion(101)));
	assert_eq!(tracked.get(&FlowId(3)).copied(), Some(CommitVersion(103)));
	assert_eq!(tracked.get(&FlowId(2)).copied(), None, "the failed slice must not advance its flow");
}

fn control_slice(emitted: bool) -> FlowSlice {
	let mut slice = FlowSlice::empty();
	slice.checkpoints = vec![(FlowId(1), checkpoint_at(5))];
	slice.emitted = emitted;
	slice
}

fn commit_one(te: &TestEngine, handle: &CommitterHandle, slice: FlowSlice) -> CommitVersion {
	let replies = SliceReplies::new(1);
	send_slice(handle, slice, replies.reply(0));
	replies.wait(&te.actor_system());
	replies.versions()[0].1
}

#[test]
fn a_slice_that_emitted_without_writing_records_output() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, committer) = build_committer_actor(&engine);

	commit_one(&te, &handle, control_slice(false));
	assert_eq!(
		committer.materialization.materialized_through(),
		CommitVersion(0),
		"a control-only slice produced no output, or the assertion below says nothing"
	);

	let version = commit_one(&te, &handle, control_slice(true));

	assert!(version > CommitVersion(0), "the checkpoint must commit, or no version can be recorded");
	assert_eq!(committer.materialization.materialized_through(), version);
}

fn row(number: u64) -> EncodedKey {
	RowKey::encoded(StorageId::view(1), RowNumber(number))
}

fn series_row(sequence: u64) -> EncodedKey {
	SeriesRowKey {
		storage: StorageId::view(2),
		variant_tag: None,
		key: 1,
		sequence,
	}
	.encode()
}

fn index_entry(value: u8) -> EncodedKey {
	PartitionKey::new(ObjectId::View(ViewId(1)), Partition::from_encoded(&u128::to_be_bytes(u128::from(value))))
		.encode()
}

fn payload(tag: u8) -> EncodedBytes {
	EncodedBytes(CowVec::new(vec![tag; 4]))
}

fn tagged(encoded: &EncodedKey) -> TaggedKey {
	TaggedKey::decode(encoded).expect("a fixture key must decode")
}

fn seed(engine: &StandardEngine, rows: &[(EncodedKey, u8)]) {
	let mut txn = engine.begin_command(IdentityId::system()).expect("begin seed");
	for (key, tag) in rows {
		txn.set(vec![(tagged(key), payload(*tag))]).expect("seed row");
	}
	txn.commit().expect("commit seed");
}

fn commit_pending(te: &TestEngine, pending: &Pending) -> (Vec<Vec<EncodedKey>>, Vec<Delta>) {
	let engine = te.inner();
	let reads = Arc::new(RecordedReads {
		calls: Mutex::new(Vec::new()),
	});
	engine.multi().store().set_testing_hooks(reads.clone());
	let mut commit = engine.begin_deferred_flow_commit().expect("begin");
	apply_pending_writes(&mut commit, pending).expect("apply pending writes");
	let version = commit.commit().expect("commit").version;
	engine.multi().store().clear_testing_hooks();
	let entry: Arc<CommitEntry> = te
		.commit_entries()
		.into_iter()
		.find(|entry| entry.version.commit == version)
		.expect("the commit must reach the commit queue");
	let calls = reads
		.calls
		.lock()
		.iter()
		.map(|(keys, _)| keys.clone())
		.filter(|keys| keys.iter().any(|key| matches!(KeyTag::of(key), Some(KeyTag::Row | KeyTag::SeriesRow))))
		.collect();
	(calls, entry.deltas.clone())
}

fn insert(key: EncodedKey, tag: u8) -> Delta {
	Delta::Set {
		key: tagged(&key),
		bytes: payload(tag),
		pre: SetPre::Absent,
	}
}

fn update(key: EncodedKey, pre: u8, post: u8) -> Delta {
	Delta::Set {
		key: tagged(&key),
		bytes: payload(post),
		pre: SetPre::Present(payload(pre)),
	}
}

fn delete(key: EncodedKey, tag: u8, visible: bool) -> Delta {
	let pre = payload(tag);
	Delta::Remove {
		key: tagged(&key),
		announce: if visible {
			RemoveAnnounce::Announced {
				pre,
			}
		} else {
			RemoveAnnounce::Unobserved {
				pre,
			}
		},
	}
}

#[test]
fn a_slice_reads_every_remove_pre_image_in_one_batch_and_announces_the_same_deletes() {
	let te = TestEngine::builder().with_commit_queue().build();
	seed(
		te.inner(),
		&[
			(row(1), 11),
			(row(3), 13),
			(row(4), 14),
			(series_row(1), 21),
			(series_row(2), 22),
			(index_entry(101), 31),
			(index_entry(102), 32),
			(index_entry(104), 34),
		],
	);

	let mut pending = Pending::new();
	pending.insert(vec![row(5)], vec![payload(15)]);
	pending.insert(vec![index_entry(104)], vec![payload(44)]);
	pending.remove_silent(row(4));
	pending.remove(vec![row(1)]);
	pending.remove(vec![series_row(1)]);
	pending.remove(vec![index_entry(101)]);
	pending.remove(vec![row(6)]);
	pending.remove(vec![series_row(3)]);
	pending.remove_unobserved(row(3));
	pending.remove_unobserved(series_row(2));
	pending.remove_unobserved(index_entry(102));
	pending.remove_unobserved(index_entry(103));
	pending.remove_unobserved(row(7));

	let (reads, changes) = commit_pending(&te, &pending);

	assert_eq!(
		changes,
		vec![
			insert(row(5), 15),
			update(index_entry(104), 34, 44),
			delete(row(1), 11, true),
			delete(series_row(1), 21, true),
			delete(index_entry(101), 31, true),
			delete(row(3), 13, false),
			delete(series_row(2), 22, false),
			delete(index_entry(102), 32, false),
		]
	);

	let mut query = te.inner().begin_query(IdentityId::system()).expect("begin query");
	for key in [row(1), row(3), row(4), row(6), row(7), series_row(1), series_row(2), index_entry(101)] {
		assert!(
			Transaction::Query(&mut query)
				.get(&[tagged(&key)])
				.map(|mut found| found.pop().flatten())
				.expect("read removed row")
				.is_none(),
			"every remove must land, the silent one included"
		);
	}

	assert_eq!(reads.len(), 1, "every pre-image comes from one batch read");
	for (kind, tag, gets) in [
		("row", KeyTag::Row, 5),
		("series row", KeyTag::SeriesRow, 3),
		("view partition", KeyTag::Partition, 4),
	] {
		assert_eq!(
			reads[0].iter().filter(|key| KeyTag::of(key) == Some(tag)).count(),
			gets,
			"{kind}: no point read, every set and every announced or unobserved remove in the one batch"
		);
	}
}

#[test]
fn a_slice_reaches_the_commit_entry_in_the_order_its_flows_wrote_it() {
	let te = TestEngine::builder().with_commit_queue().build();
	seed(te.inner(), &[(row(2), 12), (series_row(1), 21)]);

	let mut pending = Pending::new();
	pending.insert(vec![row(1)], vec![payload(1)]);
	pending.remove(vec![row(2)]);
	pending.insert(vec![row(3)], vec![payload(3)]);
	pending.remove_unobserved(series_row(1));
	pending.insert(vec![index_entry(1)], vec![payload(5)]);

	let (_, changes) = commit_pending(&te, &pending);

	assert_eq!(
		changes,
		vec![
			insert(row(1), 1),
			delete(row(2), 12, true),
			insert(row(3), 3),
			delete(series_row(1), 21, false),
			insert(index_entry(1), 5),
		]
	);
}

#[test]
fn a_set_classified_absent_commits_as_an_insert_without_reading_its_old_value() {
	// Without honoring the classification every new view row costs a store read in the commit.
	let te = TestEngine::builder().with_commit_queue().build();
	seed(te.inner(), &[(row(2), 12)]);

	let mut pending = Pending::new();
	pending.classify(row(1), false);
	pending.insert(vec![row(1)], vec![payload(1)]);
	pending.insert(vec![row(2)], vec![payload(2)]);

	let (reads, changes) = commit_pending(&te, &pending);

	assert_eq!(reads, vec![vec![row(2)]], "only the unclassified set may read its old value");
	assert_eq!(changes, vec![insert(row(1), 1), update(row(2), 12, 2)]);
}

#[test]
fn sets_classified_absent_keep_their_place_between_plain_sets_and_removes() {
	// Without flushing each run in order, a classified set would jump ahead of the writes before it.
	let te = TestEngine::builder().with_commit_queue().build();
	seed(te.inner(), &[(row(2), 12), (row(4), 14)]);

	let mut pending = Pending::new();
	pending.insert(vec![row(2)], vec![payload(2)]);
	pending.classify(row(1), false);
	pending.insert(vec![row(1)], vec![payload(1)]);
	pending.remove(vec![row(4)]);
	pending.classify(row(3), false);
	pending.insert(vec![row(3)], vec![payload(3)]);

	let (_, changes) = commit_pending(&te, &pending);

	assert_eq!(
		changes,
		vec![update(row(2), 12, 2), insert(row(1), 1), delete(row(4), 14, true), insert(row(3), 3)]
	);
}

#[test]
fn a_set_classified_absent_in_a_later_merged_layer_keeps_the_old_value_an_earlier_layer_removed() {
	// Without dropping the later layer's mark, a stored row re-inserted after its remove is reported as new.
	let te = TestEngine::builder().with_commit_queue().build();
	seed(te.inner(), &[(row(1), 11)]);

	let mut removing = Pending::new();
	removing.remove(vec![row(1)]);
	let mut inserting = Pending::new();
	inserting.classify(row(1), false);
	inserting.insert(vec![row(1)], vec![payload(2)]);

	let (reads, changes) = commit_pending(&te, &Pending::merged(vec![removing, inserting]));

	assert_eq!(reads, vec![vec![row(1)]], "the re-inserted row must read its old value");
	assert_eq!(changes, vec![update(row(1), 11, 2)]);
}

struct FailingSizing(OperatorId);

impl PersistentHooks for FailingSizing {
	fn on_measure(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		if operator != self.0 {
			return Ok(());
		}
		Err(StoreOperatorError::Backend {
			message: "the disk went away".to_string(),
		})
	}
}

fn blind_slice(operator: OperatorId, inner: &GroupStateKey, index: u64) -> FlowSlice {
	let (group, keyspace, suffix) =
		OperatorStateKey::decode_inner(inner.as_slice()).expect("test fixture group-state key must decode");
	let mut combined = Pending::new();
	combined.insert(
		vec![OperatorStateKey::encoded(operator, group, keyspace, suffix)],
		vec![EncodedPodRow::new(&[index as u8; 4]).into_bytes()],
	);
	combined.insert(vec![synthetic_key(index)], vec![EncodedBytes(CowVec::new(vec![index as u8; 4]))]);
	let mut slice = FlowSlice::empty();
	slice.combined = combined;
	slice.source = Some(SourceVersion(7));
	slice.checkpoints = vec![(FlowId(index), checkpoint_at(100 + index))];
	slice
}

#[test]
fn a_slice_whose_state_sizing_fails_fails_alone_and_the_rest_of_its_group_commits() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let failing = OperatorId(9);
	let healthy = OperatorId(10);
	let store = buffered_store(
		&engine.spawner(),
		OperatorPersistentConfig::opened(PersistentTier::testing(Arc::new(FailingSizing(failing)))),
	);
	let inner = state_inner(b"k");
	let before = EncodedPodRow::new(&[0; 4]);
	store.apply_batch_with_checkpoints(
		&[
			OperatorWrite::Insert {
				operator: failing,
				key: inner.clone(),
				post: before.clone(),
			},
			OperatorWrite::Insert {
				operator: healthy,
				key: inner.clone(),
				post: before.clone(),
			},
		],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	)
	.unwrap();
	store.flush_all();
	assert_eq!(
		store.buffer_metrics().backlog,
		ByteSize::ZERO,
		"precondition: a buffered row is sized from the buffer and never reaches the faulting tier"
	);

	let committer = Committer::new(
		engine.clone(),
		FlowPositionTracker::new(),
		FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new()),
		store.clone(),
	);
	let replies = SliceReplies::new(2);
	committer.commit_slices(
		"commit-test",
		Arc::new(vec![blind_slice(failing, &inner, 1), blind_slice(healthy, &inner, 2)]),
		vec![(0, replies.reply(0)), (1, replies.reply(1))],
	);
	replies.wait(&te.actor_system());

	let mut results: Vec<(usize, bool)> =
		replies.results.lock().iter().map(|(index, result)| (*index, result.is_ok())).collect();
	results.sort();
	assert_eq!(results, vec![(0, false), (1, true)], "only the member whose sizing failed may fail");
	assert_eq!(
		store.state_get(failing, from_ref(&inner)).unwrap().pop().flatten(),
		Some(before),
		"the failed member must leave its operator state as it was"
	);
	assert_eq!(
		store.state_get(healthy, from_ref(&inner)).unwrap().pop().flatten(),
		Some(EncodedPodRow::new(&[2; 4])),
		"the committed member must apply its operator state"
	);
	assert_eq!(store.checkpoint_get(FlowId(1)).unwrap(), None, "the failed member must not checkpoint");
	assert_eq!(store.checkpoint_get(FlowId(2)).unwrap(), Some(checkpoint_at(102)));

	let mut query = engine.begin_query(IdentityId::system()).expect("begin query");
	let row = |index: u64, query: &mut _| {
		let key = TaggedKey::decode(&synthetic_key(index)).expect("the fixture key must decode");
		Transaction::Query(query)
			.get(&[key.clone()])
			.map(|mut found| found.pop().flatten())
			.expect("read slice write")
			.is_some()
	};
	assert!(!row(1, &mut query), "the failed member's rows must not be durable");
	assert!(row(2, &mut query), "the other member's rows must commit");
}

fn logged_engine() -> TestEngine {
	TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build()
}

fn logged_sections(engine: &StandardEngine) -> Vec<(Lsn, CommitRecord)> {
	engine.multi()
		.wal()
		.replay(Lsn::FIRST)
		.expect("the commit log replays from its first record")
		.filter_map(|replayed| {
			let replayed = replayed.expect("every appended record decodes");
			match replayed.body {
				WalRecord::Multi(record) if !record.operator.slices.is_empty() => {
					Some((replayed.lsn, record))
				}
				_ => None,
			}
		})
		.collect()
}

fn plain_committer(engine: &StandardEngine, store: OperatorStore) -> Committer {
	Committer::new(
		engine.clone(),
		FlowPositionTracker::new(),
		FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new()),
		store,
	)
}

fn commit_direct(te: &TestEngine, committer: &Committer, slice: FlowSlice) -> Result<CommitVersion, ValueError> {
	let replies = SliceReplies::new(1);
	committer.commit_slices("commit-test", Arc::new(vec![slice]), vec![(0, replies.reply(0))]);
	replies.wait(&te.actor_system());
	replies.results.lock().pop().expect("the slice must reply").1
}

fn state_write(
	operator: OperatorId,
	inner: &GroupStateKey,
	tag: u8,
) -> (OperatorId, GroupStateKey, OperatorStateWrite) {
	(operator, inner.clone(), OperatorStateWrite::Set(EncodedPodRow::new(&[tag; 4])))
}

#[test]
fn a_slice_commit_logs_its_writes_and_checkpoints_in_one_record() {
	let te = logged_engine();
	let engine = te.inner().clone();
	let committer = plain_committer(&engine, engine.operator_state());
	let operator = OperatorId(3);
	let inner = state_inner(b"a");
	let mut slice = state_slice(&[(operator, &inner, 1)]);
	slice.combined.insert(vec![synthetic_key(1)], vec![EncodedBytes(CowVec::new(vec![1u8; 4]))]);

	let version = commit_direct(&te, &committer, slice).expect("the slice commits");

	let records = logged_sections(&engine);
	assert_eq!(records.len(), 1, "exactly one record carries the slice's operator section: {records:?}");
	let (_, record) = &records[0];
	assert_eq!(record.version, version, "the section rides in the record of the slice's own commit");
	assert!(!record.deltas.is_empty(), "the view rows must be in the same record as the section");
	assert_eq!(
		record.operator.slices,
		vec![OperatorSlice {
			writes: vec![state_write(operator, &inner, 1)],
			checkpoints: vec![(FlowId(1), checkpoint_at(10))],
			deletes: vec![],
			forgets: vec![],
		}]
	);
}

#[test]
fn a_slice_commit_logs_its_forgets_beside_its_writes() {
	// A forget missing from the record is never replayed, so a crash before the flush keeps the group for ever.
	let te = logged_engine();
	let engine = te.inner().clone();
	let committer = plain_committer(&engine, engine.operator_state());
	let operator = OperatorId(3);
	let inner = state_inner(b"a");
	let doomed = GroupId::hashed(Hash128(7));
	let mut slice = state_slice(&[(operator, &inner, 1)]);
	slice.combined.forget_at_flush(operator, &[doomed]);

	commit_direct(&te, &committer, slice).expect("the slice commits");

	let records = logged_sections(&engine);
	assert_eq!(records.len(), 1, "exactly one record carries the slice's operator section: {records:?}");
	assert_eq!(
		records[0].1.operator.slices,
		vec![OperatorSlice {
			writes: vec![state_write(operator, &inner, 1)],
			checkpoints: vec![(FlowId(1), checkpoint_at(10))],
			deletes: vec![],
			forgets: vec![(operator, doomed)],
		}]
	);
}

#[test]
fn a_checkpoint_behind_the_current_one_never_reaches_the_log() {
	let te = logged_engine();
	let engine = te.inner().clone();
	let committer = plain_committer(&engine, engine.operator_state());
	let inner = state_inner(b"a");
	commit_direct(&te, &committer, state_slice(&[(OperatorId(3), &inner, 1)])).expect("the first slice commits");

	let mut behind = synthetic_slice(5);
	behind.checkpoints = vec![(FlowId(1), checkpoint_at(5))];
	let result = commit_direct(&te, &committer, behind);

	assert!(result.is_err(), "a checkpoint behind the stored one must fail its slice");
	let logged: Vec<CommitVersion> = logged_sections(&engine)
		.into_iter()
		.flat_map(|(_, record)| record.operator.slices)
		.flat_map(|slice| slice.checkpoints)
		.map(|(_, checkpoint)| checkpoint.version)
		.collect();
	assert_eq!(logged, vec![CommitVersion(10)], "only the accepted checkpoint may be in the log");
	assert_eq!(committer.operators.checkpoint_get(FlowId(1)).unwrap(), Some(checkpoint_at(10)));
}

#[test]
fn a_tick_commit_logs_its_operator_writes() {
	let te = logged_engine();
	let engine = te.inner().clone();
	let (handle, _committer) = build_committer_actor(&engine);
	let operator = OperatorId(4);
	let inner = state_inner(b"t");
	let mut pending = state_slice(&[(operator, &inner, 7)]).combined;
	pending.insert(vec![synthetic_key(2)], vec![EncodedBytes(CowVec::new(vec![2u8; 4]))]);

	let (done, finished) = mpsc::channel();
	assert!(handle
		.actor_ref()
		.send(CommitterMessage::Tick {
			flow_id: FlowId(1),
			members: Vec::new(),
			source: SourceVersion(1),
			pending,
			owned_queues: Arc::default(),
			reply: Box::new(move |result| done.send(result).expect("the test waits for the tick")),
		})
		.is_ok());
	te.actor_system().await_message(&finished, "the tick must reply").expect("the tick commits");

	let records = logged_sections(&engine);
	assert_eq!(records.len(), 1, "the tick's operator writes must be in its record: {records:?}");
	assert_eq!(
		records[0].1.operator.slices,
		vec![OperatorSlice {
			writes: vec![state_write(operator, &inner, 7)],
			checkpoints: vec![],
			deletes: vec![],
			forgets: vec![],
		}]
	);
}

#[derive(Default)]
struct RecordingWalFloor {
	saved: Mutex<Vec<Lsn>>,
}

impl WalFloorCheckpoint for RecordingWalFloor {
	fn make_durable(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn saved_through(&self, through: Lsn) -> Result<(), ValueError> {
		self.saved.lock().push(through);
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}
}

#[test]
fn the_operator_store_is_applied_with_the_lsn_of_the_record() {
	let te = logged_engine();
	let engine = te.inner().clone();
	let wal_floor = Arc::new(RecordingWalFloor::default());
	let (storage, _guard) = PersistentTier::sqlite_in_memory();
	let store = buffered_store(
		&engine.spawner(),
		OperatorPersistentConfig::opened_with_checkpoint(storage, wal_floor.clone()),
	);
	let committer = plain_committer(&engine, store.clone());

	commit_direct(&te, &committer, state_slice(&[(OperatorId(5), &state_inner(b"m"), 3)]))
		.expect("the slice commits");
	store.flush_all();

	let records = logged_sections(&engine);
	assert_eq!(records.len(), 1, "one record carries the slice: {records:?}");
	assert_eq!(*wal_floor.saved.lock(), vec![records[0].0], "the flush must save exactly the record's lsn");
}

struct HeadAtGuard {
	wal: CommitWalImpl,
	heads: Mutex<Vec<Option<Lsn>>>,
}

impl WalFloorCheckpoint for HeadAtGuard {
	fn make_durable(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn saved_through(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		let head = self.wal.cursors().expect("the commit log cursors read").appended;
		self.heads.lock().push(head);
		Ok(head)
	}
}

#[test]
fn the_operator_guard_is_taken_before_the_section_reaches_the_log() {
	let te = logged_engine();
	let engine = te.inner().clone();
	let wal_floor = Arc::new(HeadAtGuard {
		wal: engine.multi().wal().clone(),
		heads: Mutex::new(Vec::new()),
	});
	let (storage, _guard) = PersistentTier::sqlite_in_memory();
	let store = buffered_store(
		&engine.spawner(),
		OperatorPersistentConfig::opened_with_checkpoint(storage, wal_floor.clone()),
	);
	let committer = plain_committer(&engine, store);

	commit_direct(&te, &committer, state_slice(&[(OperatorId(5), &state_inner(b"g"), 3)]))
		.expect("the slice commits");

	let records = logged_sections(&engine);
	assert_eq!(records.len(), 1, "one record carries the slice: {records:?}");
	let heads = wal_floor.heads.lock().clone();
	assert_eq!(heads.len(), 1, "one commit takes exactly one operator guard: {heads:?}");
	assert!(
		heads[0].is_none_or(|head| head < records[0].0),
		"the guard saw appended head {:?}, at or past its own section at lsn {:?}",
		heads[0],
		records[0].0
	);
}

#[test]
fn a_slice_group_commit_reads_the_store_once_for_its_pre_images() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	seed(&engine, &[(view_partition(1), 1), (view_partition(2), 2)]);
	let (_handle, committer) = build_committer_actor(&engine);
	let reads =
		counting_reads(&engine, &[view_partition(1), view_partition(2), view_partition(3), view_partition(4)]);

	let mut first = FlowSlice::empty();
	first.source = Some(SourceVersion(1));
	first.combined.insert(vec![view_partition(3)], vec![payload(3)]);
	first.combined.remove(vec![view_partition(1)]);
	let mut second = FlowSlice::empty();
	second.source = Some(SourceVersion(1));
	second.combined.insert(vec![view_partition(4)], vec![payload(4)]);
	second.combined.remove_unobserved(view_partition(2));
	let replies = SliceReplies::new(2);
	committer.commit_slices(
		"commit-test",
		Arc::new(vec![first, second]),
		vec![(0, replies.reply(0)), (1, replies.reply(1))],
	);
	replies.wait(&te.actor_system());
	let observed = reads.reads.load(Ordering::SeqCst);
	engine.multi().store().clear_testing_hooks();

	let versions = replies.versions();
	assert_eq!(versions.len(), 2, "both slices must commit");
	assert_eq!(versions[0].1, versions[1].1, "one group commits in one version");
	assert_eq!(observed, 1, "the group reads every pre-image of its keys in one store read");
}

#[test]
fn a_slice_with_two_layers_commits_the_same_deltas_and_layers_as_before() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, _committer) = build_committer_actor(&engine);

	let mut early = Pending::new();
	early.insert(vec![view_partition(1)], vec![payload(1)]);
	let mut late = Pending::new();
	late.insert(vec![view_partition(1)], vec![payload(2)]);
	let mut slice = FlowSlice::empty();
	slice.combined.insert(vec![view_partition(1)], vec![payload(2)]);
	slice.source = Some(SourceVersion(20));
	slice.layers = vec![(SourceVersion(10), early), (SourceVersion(20), late)];
	let version = commit_one(&te, &handle, slice);

	let entry: Arc<CommitEntry> = te
		.commit_entries()
		.into_iter()
		.find(|entry| entry.version.commit == version)
		.expect("the commit must reach the commit queue");
	assert_eq!(entry.deltas, vec![insert(view_partition(1), 1), update(view_partition(1), 1, 2)]);
	assert_eq!(entry.layers, vec![(SourceVersion(10), 0..1), (SourceVersion(20), 1..2)]);
}

#[test]
fn a_remove_only_tick_commits_silent_removes_without_reading_the_store() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	seed(&engine, &[(view_partition(1), 1), (view_partition(2), 2)]);
	let (handle, _committer) = build_committer_actor(&engine);
	let reads = counting_reads(&engine, &[view_partition(1), view_partition(2)]);

	let mut pending = Pending::new();
	pending.remove_silent(view_partition(1));
	pending.remove_silent(view_partition(2));
	send_tick(&te, &handle, pending).expect("the hand-off commits");
	let observed = reads.reads.load(Ordering::SeqCst);
	engine.multi().store().clear_testing_hooks();

	assert_eq!(observed, 0, "a silent remove never reads its old value");
	let mut query = engine.begin_query(IdentityId::system()).expect("begin query");
	for key in [view_partition(1), view_partition(2)] {
		assert!(
			Transaction::Query(&mut query)
				.get(&[tagged(&key)])
				.map(|mut found| found.pop().flatten())
				.expect("read removed row")
				.is_none(),
			"every silent remove must land"
		);
	}
}

#[test]
fn a_remove_only_tick_of_keys_already_gone_commits_and_announces_nothing() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (handle, _committer) = build_committer_actor(&engine);
	let reads = counting_reads(&engine, &[view_partition(1), view_partition(2)]);

	let mut pending = Pending::new();
	pending.remove(vec![view_partition(1), view_partition(2)]);
	let result = send_tick(&te, &handle, pending);
	let observed = reads.reads.load(Ordering::SeqCst);
	engine.multi().store().clear_testing_hooks();

	assert!(result.is_ok(), "a remove of a missing key must not fail the commit: {result:?}");
	assert_eq!(observed, 1, "the announced removes read their old values in one batch");
	let announced = te.commit_entries().into_iter().any(|entry| {
		entry.deltas.iter().any(|delta| {
			matches!(
				delta,
				Delta::Remove {
					key,
					announce: RemoveAnnounce::Announced { .. },
				} if *key == tagged(&view_partition(1)) || *key == tagged(&view_partition(2))
			)
		})
	});
	assert!(!announced, "a remove of a key nobody stored must stay silent");
}

#[test]
fn a_set_after_a_remove_only_commit_carries_no_old_value() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	seed(&engine, &[(view_partition(1), 1)]);
	let (handle, _committer) = build_committer_actor(&engine);

	let mut pending = Pending::new();
	pending.remove(vec![view_partition(1)]);
	send_tick(&te, &handle, pending).expect("the remove-only tick commits");
	let mut slice = FlowSlice::empty();
	slice.combined.insert(vec![view_partition(1)], vec![payload(2)]);
	let version = commit_one(&te, &handle, slice);

	let entry: Arc<CommitEntry> = te
		.commit_entries()
		.into_iter()
		.find(|entry| entry.version.commit == version)
		.expect("the commit must reach the commit queue");
	assert_eq!(entry.deltas, vec![insert(view_partition(1), 2)]);
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "a known stored row differs from the row in the store")]
fn a_slice_hands_the_rows_it_read_to_the_commit() {
	// A wrong row goes unnoticed only if the committer never hands it over, and then every row is read twice.
	let te = TestEngine::builder().with_commit_queue().build();
	seed(te.inner(), &[(row(1), 11)]);
	let mut pending = Pending::new();
	pending.remember(row(1), Some(payload(99)));
	pending.insert(vec![row(1)], vec![payload(12)]);
	commit_pending(&te, &pending);
}

#[test]
fn a_committed_tick_is_reported_as_output_of_the_flow_and_of_every_member() {
	// Unreported, a flow reading the view may join before it has read this commit and loses it.
	let te = TestEngine::new();
	let engine = te.inner().clone();
	let (handle, committer) = build_committer_actor(&engine);
	let mut pending = Pending::new();
	pending.insert(vec![synthetic_key(2)], vec![EncodedBytes(CowVec::new(vec![2u8; 4]))]);
	let (done, finished) = mpsc::channel();
	let tick = CommitterMessage::Tick {
		flow_id: FlowId(1),
		members: vec![FlowId(2)],
		source: SourceVersion(37),
		pending,
		owned_queues: Arc::default(),
		reply: Box::new(move |result| done.send(result).expect("the test waits for the tick")),
	};
	assert!(handle.actor_ref().send(tick).is_ok(), "send tick");
	te.actor_system().await_message(&finished, "the tick must reply").expect("the tick commits");

	assert_eq!(committer.flow_tracker.last_tick_output(FlowId(1)), Some(SourceVersion(37)));
	assert_eq!(committer.flow_tracker.last_tick_output(FlowId(2)), Some(SourceVersion(37)));
}
