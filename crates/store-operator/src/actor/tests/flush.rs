// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread,
	time::Instant,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
	},
	key::{
		operator::{
			keyspace::join::JoinLeft,
			state::{GroupStateKey, group::GroupId},
		},
		typed::direction::Asc,
	},
	state::typed::typed_key,
};
use reifydb_runtime::{
	actor::{
		context::{CancellationToken, Context},
		system::ActorSystem,
		traits::{Actor, Directive},
	},
	context::clock::Clock,
	shutdown::Shutdown,
	sync::waiter::WaiterHandle,
};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_value::{
	byte_size::ByteSize,
	util::hash::Hash128,
	value::{duration::Duration, row_number::RowNumber},
};
use reifydb_wal::lsn::Lsn;

use crate::{
	actor::flush::{FlushActor, FlushMessage},
	api::{Flush, Metrics, StateRead, StateWrite},
	config::{BufferLimits, MemoryOnlyConfig, OperatorPersistentConfig},
	flush::FlushProbe,
	persistent::{PersistentTier, sqlite::SqlitePersistent},
	store::{
		OperatorStore,
		buffered_disk::BufferedDiskOperatorStore,
		tests::{buffered_disk::buffered_disk, next_lsn},
	},
	types::{BufferedState, FlushBatch, OperatorWrite, StagedWrite},
};

const OP_A: OperatorId = OperatorId(1);
const OP_B: OperatorId = OperatorId(2);
const FLOW: FlowId = FlowId(7);
const INTERVAL: Duration = Duration::from_seconds_const(3600);

fn store_with(limits: BufferLimits) -> (BufferedDiskOperatorStore, SqlitePersistent, SqliteTempPathGuard) {
	let (store, guard) = buffered_disk(limits, FlushProbe::Off, OperatorPersistentConfig::opened);
	let PersistentTier::Sqlite(storage) = &store.persistent else {
		panic!("the fixture tier is sqlite")
	};
	let storage = storage.clone();
	(store, storage, guard)
}

fn store_fixture() -> (BufferedDiskOperatorStore, SqlitePersistent, SqliteTempPathGuard) {
	store_with(BufferLimits::default())
}

fn wide_limits() -> BufferLimits {
	BufferLimits {
		dirty_bytes: ByteSize::from_mib(64),
		dirty_entries: 1_000_000,
	}
}

fn actor_fixture(
	store: &BufferedDiskOperatorStore,
	cancel: CancellationToken,
) -> (FlushActor, Context<FlushMessage>, ActorSystem) {
	let actor_system = ActorSystem::testing(Clock::testing());
	let actor_ref = store.flusher.get().expect("a buffered disk store spawns its flusher").clone();
	let actor = FlushActor::new(store.clone(), INTERVAL);
	let ctx = Context::new(actor_ref, actor_system.clone(), cancel);
	(actor, ctx, actor_system)
}

fn key(suffix: u8) -> EncodedKey {
	typed_key::<JoinLeft>(GroupId::hashed(Hash128(7)), &Asc(RowNumber(suffix as u64))).into_encoded()
}

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn body(row: &EncodedPodRow) -> String {
	String::from_utf8(row.body().to_vec()).expect("test bodies are utf8")
}

fn durable(storage: &SqlitePersistent, operator: OperatorId, suffix: u8) -> Option<String> {
	storage.get(operator, &[&key(suffix)]).unwrap().pop().flatten().map(|row| body(&row))
}

fn buffered(store: &BufferedDiskOperatorStore, operator: OperatorId, suffix: u8) -> BufferedState {
	store.buffer.lookup(operator, &[&key(suffix)]).pop().expect("one answer per key")
}

fn put(store: &BufferedDiskOperatorStore, operator: OperatorId, key: EncodedKey, row: EncodedPodRow) {
	let write = match store
		.state_get(operator, &[GroupStateKey::bound_unchecked(key.clone())])
		.unwrap()
		.pop()
		.flatten()
	{
		Some(_) => OperatorWrite::Replace {
			operator,
			key: GroupStateKey::bound_unchecked(key),
			post: row,
		},
		None => OperatorWrite::Insert {
			operator,
			key: GroupStateKey::bound_unchecked(key),
			post: row,
		},
	};
	store.apply_batch_with_checkpoints(&[write], &[], &[], &[], Some(next_lsn())).unwrap();
}

fn erase(store: &BufferedDiskOperatorStore, operator: OperatorId, key: &EncodedKey) {
	store.apply_batch_with_checkpoints(
		&[OperatorWrite::Remove {
			operator,
			key: GroupStateKey::bound_unchecked(key.clone()),
		}],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	)
	.unwrap();
}

fn hold_persist(store: &BufferedDiskOperatorStore) -> (Arc<AtomicBool>, Arc<AtomicBool>) {
	let inside = Arc::new(AtomicBool::new(false));
	let release = Arc::new(AtomicBool::new(false));
	{
		let inside = Arc::clone(&inside);
		let release = Arc::clone(&release);
		*store.flush.persist_interlock.lock() = Some(Box::new(move || {
			inside.store(true, Ordering::Release);
			while !release.load(Ordering::Acquire) {
				thread::yield_now();
			}
		}));
	}
	(inside, release)
}

#[test]
fn a_buffered_write_becomes_durable_and_the_buffer_stops_shadowing_it() {
	let (store, storage, _guard) = store_fixture();
	put(&store, OP_A, key(1), row("written"));

	assert!(
		durable(&storage, OP_A, 1).is_none(),
		"the write must still be memory only before the flush; a synchronous sqlite write is exactly \
		 what the write buffer exists to remove from the flow commit path"
	);

	assert!(store.begin_flush_pending().wait(), "a healthy sqlite tier must report the flush as completed");

	assert_eq!(
		durable(&storage, OP_A, 1).as_deref(),
		Some("written"),
		"a flush that does not reach sqlite loses every operator's state on restart while memory keeps \
		 serving it, so nothing looks wrong until the process dies"
	);

	let served = store
		.state_get(OP_A, &[GroupStateKey::bound_unchecked(key(1))])
		.unwrap()
		.pop()
		.flatten()
		.expect("the key must still read back after the flush");
	assert_eq!(
		body(&served),
		"written",
		"once the settle drops the frozen layer the read has to fall through to sqlite; if the \
		 flusher had not written it first the row would vanish under a live reader"
	);
}

#[test]
fn a_buffered_tombstone_flushes_as_a_delete_so_the_row_cannot_resurrect() {
	let (store, storage, _guard) = store_fixture();
	storage.seed_durable(&[OperatorWrite::Insert {
		operator: OP_A,
		key: GroupStateKey::bound_unchecked(key(1)),
		post: row("durable"),
	}]);

	erase(&store, OP_A, &key(1));
	assert!(store.begin_flush_pending().wait(), "the tombstone must reach the flusher");

	assert!(durable(&storage, OP_A, 1).is_none(), "the tombstone must be executed as a DELETE, not skipped");
	assert!(
		store.state_get(OP_A, &[GroupStateKey::bound_unchecked(key(1))]).unwrap().pop().flatten().is_none(),
		"with the buffer drained the read reaches sqlite; a skipped delete resurrects the row the \
		 operator already removed"
	);
}

#[test]
fn a_drop_flushes_before_the_writes_recorded_after_it() {
	let (store, storage, _guard) = store_fixture();
	storage.seed_durable(&[OperatorWrite::Insert {
		operator: OP_A,
		key: GroupStateKey::bound_unchecked(key(1)),
		post: row("pre-drop-durable"),
	}]);
	storage.seed_durable(&[OperatorWrite::Insert {
		operator: OP_B,
		key: GroupStateKey::bound_unchecked(key(1)),
		post: row("neighbour"),
	}]);
	put(&store, OP_A, key(2), row("pre-drop-buffered"));

	store.drop_operator(OP_A).unwrap();
	put(&store, OP_A, key(3), row("post-drop"));

	assert!(store.begin_flush_pending().wait(), "the marker and the later write travel in one batch");

	assert_eq!(
		durable(&storage, OP_A, 3).as_deref(),
		Some("post-drop"),
		"running the writes before the markers deletes the post-drop write again, and a recreated \
		 operator silently starts from empty state"
	);
	assert!(durable(&storage, OP_A, 1).is_none(), "the marker must erase the flushed rows the drop masked");
	assert!(
		durable(&storage, OP_A, 2).is_none(),
		"a pre-drop buffered write must never be replayed into sqlite behind the drop"
	);
	assert!(
		durable(&storage, OP_B, 1).is_some(),
		"the drop is scoped to one operator, otherwise one drop wipes the whole store"
	);
}

#[test]
fn a_checkpoint_upsert_and_a_checkpoint_delete_both_reach_the_table() {
	let (store, storage, _guard) = store_fixture();

	store.flush.record_checkpoint_set(FLOW, checkpoint_at(41));
	store.flush.record_checkpoint_set(FLOW, checkpoint_at(42));
	assert!(store.begin_flush_pending().wait(), "the checkpoint batch must reach the flusher");

	assert_eq!(
		storage.checkpoint_get(FLOW).unwrap(),
		Some(checkpoint_at(42)),
		"the flushed checkpoint must be the latest recorded version; a plain INSERT would collide with \
		 the previous row and a stale version replays slices that were already applied"
	);

	store.flush.record_checkpoint_set(FLOW, checkpoint_at(99));
	assert!(store.begin_flush_pending().wait(), "a later checkpoint must overwrite the flushed one");
	assert_eq!(
		storage.checkpoint_get(FLOW).unwrap(),
		Some(checkpoint_at(99)),
		"the upsert must move the version forward rather than keep the first write"
	);

	store.flush.record_checkpoint_delete(FLOW);
	assert!(store.begin_flush_pending().wait(), "the checkpoint tombstone must reach the flusher");
	assert!(
		storage.checkpoint_get(FLOW).unwrap().is_none(),
		"a deleted checkpoint must leave the table, otherwise a dropped flow resumes from the version \
		 of a flow that no longer exists"
	);
}

#[test]
fn an_empty_flush_is_a_no_op_that_leaves_the_flusher_able_to_flush_again() {
	let (store, storage, _guard) = store_fixture();

	assert!(store.begin_flush_pending().wait(), "an empty buffer has nothing to write and must still succeed");
	assert!(store.begin_flush_pending().wait(), "a second empty flush must behave exactly like the first");

	put(&store, OP_A, key(1), row("after-the-empty-flushes"));
	assert!(store.begin_flush_pending().wait(), "the flusher must still be usable after an empty drain");

	assert_eq!(
		durable(&storage, OP_A, 1).as_deref(),
		Some("after-the-empty-flushes"),
		"an empty tick that leaves the reentrancy flag set turns every later flush into a refused drain, \
		 so the buffer grows without bound and nothing is ever persisted"
	);
}

#[test]
#[allow(clippy::disallowed_methods)]
fn a_flush_waits_for_the_running_one_instead_of_taking_a_batch_beside_it() {
	let (store, storage, _guard) = store_fixture();
	put(&store, OP_A, key(1), row("first"));
	let (inside, release) = hold_persist(&store);

	let running = {
		let store = store.clone();
		thread::spawn(move || store.flush_all())
	};
	while !inside.load(Ordering::Acquire) {
		thread::yield_now();
	}

	put(&store, OP_A, key(2), row("second"));

	let ran = Arc::new(AtomicBool::new(false));
	let second = {
		let store = store.clone();
		let ran = Arc::clone(&ran);
		thread::spawn(move || {
			store.flush_all();
			ran.store(true, Ordering::Release);
		})
	};

	thread::sleep(Duration::from_milliseconds_const(50).to_std());
	assert!(
		!ran.load(Ordering::Acquire),
		"the second flush must wait while the first is still persisting; freezing beside a running \
		 flush replaces the frozen layer, and the first batch's rows are then invisible to every reader \
		 while also not durable"
	);
	assert_eq!(
		buffered(&store, OP_A, 1),
		BufferedState::Row(row("first")),
		"the running flusher's rows stay readable until it says they are durable"
	);

	release.store(true, Ordering::Release);
	running.join().expect("the running flush must finish");
	second.join().expect("the waiting flush must finish");

	assert_eq!(durable(&storage, OP_A, 1).as_deref(), Some("first"), "the first batch reached sqlite");
	assert_eq!(
		durable(&storage, OP_A, 2).as_deref(),
		Some("second"),
		"the waiting flush wrote what arrived while it waited; returning early instead would report \
		 a durable store to a shutdown that then closes the connection under the running flusher"
	);
}

#[test]
#[allow(clippy::disallowed_methods)]
fn a_write_proceeds_while_a_flush_is_persisting() {
	let (store, _storage, _guard) = store_fixture();
	put(&store, OP_A, key(1), row("first"));
	let (inside, release) = hold_persist(&store);

	let running = {
		let store = store.clone();
		thread::spawn(move || store.flush_all())
	};
	while !inside.load(Ordering::Acquire) {
		thread::yield_now();
	}

	let wrote = Arc::new(AtomicBool::new(false));
	let writer = {
		let store = store.clone();
		let wrote = Arc::clone(&wrote);
		thread::spawn(move || {
			put(&store, OP_A, key(2), row("second"));
			wrote.store(true, Ordering::Release);
		})
	};

	let deadline = Instant::now() + Duration::from_milliseconds_const(2_000).to_std();
	while !wrote.load(Ordering::Acquire) && Instant::now() < deadline {
		thread::yield_now();
	}
	assert!(
		wrote.load(Ordering::Acquire),
		"an apply must not wait for the sqlite commit; holding the drain guard across persist puts every \
		 operator-state write behind the whole drain instead of behind one commit"
	);

	release.store(true, Ordering::Release);
	running.join().expect("the running flush must finish");
	writer.join().expect("the writer must finish");

	let read = store.state_get(OP_A, &[GroupStateKey::bound_unchecked(key(2))]).unwrap().pop().flatten();
	assert_eq!(
		read.map(|row| body(&row)).as_deref(),
		Some("second"),
		"the write taken during the flush must survive the flush that ran beside it"
	);
}

#[test]
fn a_cancelled_flusher_answers_the_pending_flush_instead_of_eating_it() {
	let (store, storage, _guard) = store_fixture();
	let cancel = CancellationToken::new();
	let (actor, ctx, _system) = actor_fixture(&store, cancel.clone());
	let mut state = actor.init(&ctx);

	put(&store, OP_A, key(1), row("pending-at-cancel"));
	cancel.cancel();

	let waiter = Arc::new(WaiterHandle::new());
	let directive = actor.handle(
		&mut state,
		FlushMessage::FlushPending {
			waiter: Arc::clone(&waiter),
		},
		&ctx,
	);

	assert!(matches!(directive, Directive::Stop), "a cancelled flusher must still stop");
	assert!(
		waiter.wait_timeout(Duration::from_milliseconds_const(1)),
		"the waiter must be notified before the actor leaves; an unanswered caller waits out the full \
		 timeout and then aborts the process on a flush that actually succeeded"
	);
	assert_eq!(
		durable(&storage, OP_A, 1).as_deref(),
		Some("pending-at-cancel"),
		"the cancelled path must still drain, otherwise the reply is a lie in the other direction"
	);
}

#[test]
#[should_panic(expected = "operator state flush ran without an open connection")]
fn a_flush_that_cannot_reach_sqlite_panics_instead_of_dropping_the_batch() {
	let (store, storage, _guard) = store_fixture();

	put(&store, OP_A, key(1), row("never-written"));
	storage.shutdown().unwrap();

	store.flush_all();
}

#[test]
fn a_batch_spanning_more_than_one_chunk_writes_and_removes_every_row() {
	let (store, storage, _guard) = store_fixture();
	let suffixes: Vec<u8> = (0..150).collect();

	for &suffix in &suffixes {
		put(&store, OP_A, key(suffix), row("chunked"));
	}
	assert!(
		store.begin_flush_pending().wait(),
		"a set batch spanning a full 100-row chunk plus a 50-row remainder must still flush in one call"
	);
	for &suffix in &suffixes {
		assert_eq!(
			durable(&storage, OP_A, suffix).as_deref(),
			Some("chunked"),
			"every row must land regardless of which chunk it was batched into, or a stale VM-compiled plan \
			 silently drops rows past the first chunk"
		);
	}

	for &suffix in &suffixes {
		erase(&store, OP_A, &key(suffix));
	}
	assert!(
		store.begin_flush_pending().wait(),
		"a remove batch spanning a full chunk plus a remainder must also flush in one call"
	);
	for &suffix in &suffixes {
		assert!(
			durable(&storage, OP_A, suffix).is_none(),
			"every row must be deleted regardless of which chunk it was batched into"
		);
	}
}

#[test]
fn the_memory_only_store_reports_a_flush_as_complete_without_a_flusher() {
	let store = OperatorStore::memory_only(MemoryOnlyConfig {});

	assert!(
		store.begin_flush_pending().wait(),
		"a memory only store has nothing to persist, so reporting failure would abort a shutdown that is \
		 already as durable as it can be"
	);
}

#[test]
fn a_buffer_far_past_its_limits_is_still_drained_completely_by_one_flush() {
	let (store, storage, _guard) = store_with(BufferLimits {
		dirty_bytes: ByteSize::from_bytes(64),
		dirty_entries: 8,
	});
	for index in 0..67 {
		put(&store, OP_A, key(index), row(&format!("v{index}")));
	}

	store.flush_all();

	for index in 0..67 {
		assert_eq!(
			durable(&storage, OP_A, index),
			Some(format!("v{index}")),
			"every buffered row must carry its own value to sqlite"
		);
	}
	assert!(!store.flush.pending(&store.buffer), "a completed flush must leave nothing behind for the next tick");
}

#[test]
fn a_key_rewritten_between_two_flushes_ends_durable_as_the_later_value() {
	let (store, storage, _guard) = store_with(wide_limits());
	put(&store, OP_A, key(1), row("early"));
	put(&store, OP_A, key(3), row("tail"));

	store.flush_once();
	assert_eq!(durable(&storage, OP_A, 1).as_deref(), Some("early"));

	put(&store, OP_A, key(1), row("late"));
	store.flush_once();

	assert_eq!(
		durable(&storage, OP_A, 1).as_deref(),
		Some("late"),
		"the rewrite must win; a flush that replays the earlier value rolls the key back under a reader \
		 that already saw the newer one"
	);
	assert_eq!(durable(&storage, OP_A, 3).as_deref(), Some("tail"));
}

#[test]
fn a_shutdown_drains_a_buffer_far_past_its_limits() {
	let (store, storage, _guard) = store_with(BufferLimits {
		dirty_bytes: ByteSize::from_bytes(64),
		dirty_entries: 4,
	});
	let (actor, ctx, _system) = actor_fixture(&store, CancellationToken::new());
	let mut state = actor.init(&ctx);

	for index in 0..41 {
		put(&store, OP_A, key(index), row("at-shutdown"));
	}
	let directive = actor.handle(&mut state, FlushMessage::Shutdown, &ctx);

	assert!(matches!(directive, Directive::Stop), "the shutdown message must still stop the actor");
	for index in 0..41 {
		assert_eq!(
			durable(&storage, OP_A, index).as_deref(),
			Some("at-shutdown"),
			"key {index} was committed and acknowledged, so a shutdown that leaves it in memory loses it"
		);
	}
	assert!(!store.flush.pending(&store.buffer), "the shutdown drain must empty the buffer, not bound it");
}

#[test]
fn a_cancelled_flusher_also_drains_a_buffer_far_past_its_limits() {
	let (store, storage, _guard) = store_with(BufferLimits {
		dirty_bytes: ByteSize::from_bytes(64),
		dirty_entries: 4,
	});
	let cancel = CancellationToken::new();
	let (actor, ctx, _system) = actor_fixture(&store, cancel.clone());
	let mut state = actor.init(&ctx);

	for index in 0..37 {
		put(&store, OP_A, key(index), row("at-cancel"));
	}
	cancel.cancel();
	let waiter = Arc::new(WaiterHandle::new());
	actor.handle(
		&mut state,
		FlushMessage::FlushPending {
			waiter: Arc::clone(&waiter),
		},
		&ctx,
	);

	for index in 0..37 {
		assert_eq!(
			durable(&storage, OP_A, index).as_deref(),
			Some("at-cancel"),
			"key {index} must be durable before the cancelled flusher answers its waiter"
		);
	}
}

#[test]
#[allow(clippy::disallowed_methods)]
fn a_buffer_that_crosses_the_byte_limit_is_flushed_without_waiting_for_the_interval() {
	let entries = 16u8;
	let (probe, _probe_storage, _probe_guard) = store_with(wide_limits());
	for index in 0..entries - 1 {
		put(&probe, OP_A, key(index), row("under-the-limit"));
	}
	let resting = probe.buffer.dirty().0;
	let (store, storage, _guard) = store_with(BufferLimits {
		dirty_bytes: resting,
		dirty_entries: 1_000_000,
	});

	for index in 0..entries - 1 {
		put(&store, OP_A, key(index), row("under-the-limit"));
	}
	thread::sleep(Duration::from_milliseconds_const(100).to_std());
	assert!(
		durable(&storage, OP_A, 0).is_none(),
		"a buffer resting exactly on the byte limit must not be flushed early; the limit is the window, \
		 and a trigger that fires on it stops the buffer batching at all"
	);

	put(&store, OP_A, key(entries - 1), row("under-the-limit"));

	let deadline = Instant::now() + Duration::from_seconds_const(5).to_std();
	while Instant::now() < deadline && (durable(&storage, OP_A, 0).is_none() || store.buffer.dirty().0 > resting) {
		thread::sleep(Duration::from_milliseconds_const(5).to_std());
	}
	assert_eq!(
		durable(&storage, OP_A, 0).as_deref(),
		Some("under-the-limit"),
		"crossing the byte limit must make the buffer durable on its own; the flush interval here \
		 is far away, so anything less means only the timer can ever drain the buffer"
	);
	assert!(
		store.buffer.dirty().0 <= resting,
		"the pressure flush must leave the buffer at or under its limit; one that stops before it gets \
		 there lets the buffer grow without bound"
	);
}

#[test]
fn a_flush_over_the_limit_drains_the_whole_flow_and_its_checkpoint_in_one_pass() {
	let (store, storage, _guard) = store_with(BufferLimits {
		dirty_bytes: ByteSize::from_kib(64),
		dirty_entries: 1_000_000,
	});
	let large = "x".repeat(64 * 1024);
	let rows = 64u8;
	let mut writes: Vec<OperatorWrite> = (0..rows)
		.map(|index| OperatorWrite::Insert {
			operator: OP_A,
			key: GroupStateKey::bound_unchecked(key(index)),
			post: row(&large),
		})
		.collect();
	writes.push(OperatorWrite::Insert {
		operator: OP_B,
		key: GroupStateKey::bound_unchecked(key(rows)),
		post: row(&large),
	});
	store.apply_batch_with_checkpoints(&writes, &[(FLOW, checkpoint_at(41))], &[], &[], None).unwrap();

	store.flush_once();

	for index in 0..rows {
		assert!(durable(&storage, OP_A, index).is_some(), "row {index} of the flow was stranded in memory");
	}
	assert!(
		durable(&storage, OP_B, rows).is_some(),
		"both operators of the flow must leave in one pass; stopping at the byte limit between them \
		 strands the second operator's rows while the flow's checkpoint claims they are applied"
	);
	assert_eq!(
		storage.checkpoint_get(FLOW).unwrap(),
		Some(checkpoint_at(41)),
		"the checkpoint must ride out in the same pass as the last of its flow's state; written earlier \
		 it replays nothing, written later a crash between the two replays state that is already durable"
	);
	assert_eq!(store.buffer_metrics().slices, 1, "one pass must carry the whole flow");
}

#[test]
fn a_store_with_no_limits_given_keeps_the_compiled_testing_defaults() {
	let limits = BufferLimits::default();

	assert_eq!(
		limits.dirty_bytes,
		ByteSize::from_kib(64),
		"the compiled byte limit must be the testing value under a test build"
	);
	assert_eq!(limits.dirty_entries, 640, "the compiled entry limit must be the testing value under a test build");
}

#[test]
#[allow(clippy::disallowed_methods)]
fn a_buffer_that_fills_with_tombstones_flushes_even_though_they_cost_almost_no_bytes() {
	let limit = 32u64;
	let (store, _storage, _guard) = store_with(BufferLimits {
		dirty_entries: limit,
		..BufferLimits::default()
	});

	for index in 0..=limit as u8 {
		erase(&store, OP_A, &key(index));
	}
	assert!(
		store.buffer.dirty().0.as_bytes() * 8 < BufferLimits::default().dirty_bytes.as_bytes(),
		"the flood must stay an order of magnitude under the byte limit, or this test proves nothing about \
		 the entry trigger"
	);

	let deadline = Instant::now() + Duration::from_seconds_const(5).to_std();
	while Instant::now() < deadline && store.buffer.dirty().1 > limit {
		thread::sleep(Duration::from_milliseconds_const(5).to_std());
	}
	assert!(
		store.buffer.dirty().1 <= limit,
		"a tombstone carries a key but no row, so it is nearly free in bytes and can never trip the byte \
		 limit; without an entry limit the buffer grows without bound; it holds {} entries against {}",
		store.buffer.dirty().1,
		limit
	);
}

#[test]
#[allow(clippy::disallowed_methods)]
fn a_tombstone_count_resting_on_the_entry_limit_does_not_flush() {
	let limit = 32u64;
	let (store, _storage, _guard) = store_with(BufferLimits {
		dirty_entries: limit,
		..BufferLimits::default()
	});

	for index in 0..limit as u8 {
		erase(&store, OP_A, &key(index));
	}

	thread::sleep(Duration::from_milliseconds_const(100).to_std());
	assert_eq!(
		store.buffer.dirty().1,
		limit,
		"the entry limit is the window, exactly as the byte limit is; a trigger that fires on it stops the \
		 buffer batching at all"
	);
}

trait SeedDurable {
	fn seed_durable(&self, writes: &[OperatorWrite]);
}

impl SeedDurable for SqlitePersistent {
	fn seed_durable(&self, writes: &[OperatorWrite]) {
		let mut batch = FlushBatch::default();
		for write in writes {
			let (operator, key, post) = match write {
				OperatorWrite::Insert {
					operator,
					key,
					post,
				} => (*operator, key, Some(post.clone())),
				OperatorWrite::Replace {
					operator,
					key,
					post,
					..
				} => (*operator, key, Some(post.clone())),
				OperatorWrite::Remove {
					operator,
					key,
					..
				} => (*operator, key, None),
			};
			let write = match post {
				Some(row) => StagedWrite::Set(row),
				None => StagedWrite::Remove,
			};
			batch.writes.push((operator, key.clone(), write));
		}
		self.flush_batch(&batch);
	}
}

fn checkpoint_at(version: u64) -> FlowCheckpoint {
	FlowCheckpoint {
		version: CommitVersion(version),
		lsn: Lsn::new(version + 1_000),
	}
}
