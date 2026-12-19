// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_core::{
	interface::{catalog::flow::OperatorId, store::WalFloorCheckpoint},
	key::operator::{
		keyspace::operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
		state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
	},
};
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_testing::keyspace::suffix_bytes;
use reifydb_value::error::ValueError;
use reifydb_wal::lsn::Lsn;

use super::{OP, flush, group, key, next_lsn, row, store_fixture};
use crate::{
	config::{OperatorPersistentConfig, OperatorStoreConfig},
	error::StoreOperatorError,
	persistent::{PersistentTier, sqlite::SqlitePersistent, testing::PersistentHooks},
	range::{OperatorRangeConfig, RangeSink},
	store::StandardOperatorStore,
	types::{BufferedState, OperatorWrite},
};

const OTHER: OperatorId = OperatorId(2);
const TTL: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY;
const AGE_OUT: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT;
const META: KeyspaceId = KeyspaceId::SOURCE_WATERMARK;

fn suffix(keyspace: KeyspaceId, seed: u64) -> Vec<u8> {
	// Queue ids left the keyspace catalogue, so their width comes from the queue spec.
	let Some(slot) = operator_queue_slot(keyspace) else {
		return suffix_bytes(keyspace, seed);
	};
	let width = OPERATOR_QUEUES[slot].width.expect("a fixture queue must declare a fixed key width");
	let mut bytes = vec![0u8; width];
	let seed = seed.to_be_bytes();
	let take = seed.len().min(width);
	bytes[width - take..].copy_from_slice(&seed[seed.len() - take..]);
	bytes
}

fn queue_key(queue: KeyspaceId, seed: u64) -> GroupStateKey {
	OperatorStateKey::inner_encoded(GroupId::ROOT, queue, suffix(queue, seed))
}

fn queue_insert(operator: OperatorId, queue: KeyspaceId, seed: u64, value: &str) -> OperatorWrite {
	OperatorWrite::Insert {
		operator,
		key: queue_key(queue, seed),
		post: row(value),
	}
}

fn queue_remove(operator: OperatorId, queue: KeyspaceId, seed: u64) -> OperatorWrite {
	OperatorWrite::Remove {
		operator,
		key: queue_key(queue, seed),
	}
}

fn apply(store: &StandardOperatorStore, writes: &[OperatorWrite]) {
	store.apply_batch_with_checkpoints(writes, &[], &[], &[], Some(next_lsn())).unwrap();
}

fn replay(store: &StandardOperatorStore, slice: &[(OperatorId, GroupStateKey, Option<&str>)]) {
	// Mirrors the boot replay: classify each write against what the store answers right now.
	let probes: Vec<(OperatorId, GroupStateKey)> =
		slice.iter().map(|(operator, key, _)| (*operator, key.clone())).collect();
	let existed = store.state_exists(&probes).unwrap();
	let mut seen: Vec<(OperatorId, GroupStateKey, bool)> = Vec::new();
	let writes: Vec<OperatorWrite> = slice
		.iter()
		.zip(existed)
		.map(|((operator, key, post), existed)| {
			let existed = seen
				.iter()
				.rev()
				.find(|(o, k, _)| o == operator && k == key)
				.map(|(_, _, present)| *present)
				.unwrap_or(existed);
			seen.push((*operator, key.clone(), post.is_some()));
			match (post, existed) {
				(Some(value), true) => OperatorWrite::Replace {
					operator: *operator,
					key: key.clone(),
					post: row(value),
				},
				(Some(value), false) => OperatorWrite::Insert {
					operator: *operator,
					key: key.clone(),
					post: row(value),
				},
				(None, _) => OperatorWrite::Remove {
					operator: *operator,
					key: key.clone(),
				},
			}
		})
		.collect();
	apply(store, &writes);
}

fn queued(store: &StandardOperatorStore, operator: OperatorId, queue: KeyspaceId, seed: u64) -> Option<String> {
	store.resident
		.operator_queues()
		.snapshot(operator, queue)
		.get(&suffix(queue, seed))
		.map(|row| String::from_utf8(row.body().to_vec()).unwrap())
}

#[test]
fn a_mixed_batch_puts_queue_keys_only_in_the_queue_store() {
	// A queue key in resident or the typed tables is the dead-entry walk this plan removes; a state key in the
	// queue store is lost at flush.
	let (store, _guard) = store_fixture();
	let state = GroupStateKey::bound_unchecked(key(1));
	let meta = OperatorStateKey::inner_encoded(GroupId::ROOT, META, suffix(META, 0));
	apply(
		&store,
		&[
			OperatorWrite::Insert {
				operator: OP,
				key: state.clone(),
				post: row("state"),
			},
			queue_insert(OP, TTL, 3, "due"),
			OperatorWrite::Insert {
				operator: OP,
				key: meta.clone(),
				post: row("meta"),
			},
		],
	);

	assert_eq!(queued(&store, OP, TTL, 3).as_deref(), Some("due"));
	let queue = queue_key(TTL, 3);
	assert_eq!(store.resident.lookup_state(OP, queue.as_encoded()), BufferedState::Absent);
	assert_eq!(store.range.lookup(OP, queue.as_encoded()), None, "the range tier must never learn a queue key");
	let occupied = store.occupancy.occupied(OP);
	assert!(occupied.contains(&KeyspaceId::JOIN_LEFT) && occupied.contains(&META), "{occupied:?}");
	assert!(!occupied.contains(&TTL), "occupancy must not hold a queue keyspace: {occupied:?}");
	let found = store.state_get(OP, &[state, meta]).unwrap();
	assert_eq!(found, vec![Some(row("state")), Some(row("meta"))]);

	flush(&store);
	assert!(
		!store.occupied_keyspaces(OP).unwrap().contains(&TTL),
		"a flushed queue key must not land in the typed state tables"
	);
	assert_eq!(queued(&store, OP, TTL, 3).as_deref(), Some("due"));
}

struct SilentFloor;

impl WalFloorCheckpoint for SilentFloor {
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
		Ok(None)
	}
}

fn floored_store() -> (StandardOperatorStore, SqliteTempPathGuard) {
	// Without a commit log floor attached the flush never writes a saved lsn, so applied would be invisible.
	let clock = Clock::testing();
	let actor_system = ActorSystem::testing(clock);
	let (storage, guard) = SqlitePersistent::in_memory();
	let store = StandardOperatorStore::new(OperatorStoreConfig {
		resident: Default::default(),
		persistent: Some(OperatorPersistentConfig::opened_with_checkpoint(
			PersistentTier::Sqlite(storage),
			Arc::new(SilentFloor),
		)),
		range: Some(OperatorRangeConfig::testing()),
		spawner: actor_system.spawner(),
	});
	(store, guard)
}

#[test]
fn a_queue_only_batch_still_moves_the_saved_lsn() {
	// If a queue-only commit does not move applied, the flush floor stays behind it and a restart replays it
	// forever.
	let (store, _guard) = floored_store();
	let lsn = next_lsn();
	store.apply_batch_with_checkpoints(&[queue_insert(OP, TTL, 1, "due")], &[], &[], &[], Some(lsn)).unwrap();

	flush(&store);

	assert_eq!(store.saved_lsn().unwrap(), Some(lsn));
}

#[test]
fn replaying_the_same_queue_slice_twice_leaves_the_same_queue() {
	// Boot replays slices the loaded snapshot already holds; a replay that is not idempotent doubles or loses
	// entries.
	let (store, _guard) = store_fixture();
	let slice = [
		(OP, queue_key(TTL, 1), Some("one")),
		(OP, queue_key(TTL, 2), Some("two")),
		(OP, queue_key(TTL, 1), None),
		(OP, queue_key(AGE_OUT, 5), Some("five")),
	];
	replay(&store, &slice);
	let ttl = store.resident.operator_queues().snapshot(OP, TTL);
	let age_out = store.resident.operator_queues().snapshot(OP, AGE_OUT);

	replay(&store, &slice);

	let again = store.resident.operator_queues().snapshot(OP, TTL);
	assert_eq!((again.entries(), again.bytes()), (ttl.entries(), ttl.bytes()));
	assert_eq!((again.entries(), again.bytes()), (1, ttl.bytes()));
	assert_eq!(queued(&store, OP, TTL, 1), None);
	assert_eq!(queued(&store, OP, TTL, 2).as_deref(), Some("two"));
	let age_again = store.resident.operator_queues().snapshot(OP, AGE_OUT);
	assert_eq!((age_again.entries(), age_again.bytes()), (age_out.entries(), age_out.bytes()));
}

#[test]
fn removing_an_absent_queue_key_is_a_no_op() {
	// A replayed remove of a key the snapshot never held must neither fail nor touch the live entries.
	let (store, _guard) = store_fixture();
	apply(&store, &[queue_remove(OP, TTL, 9)]);
	assert!(store.resident.operator_queues().snapshot(OP, TTL).is_empty());

	apply(&store, &[queue_insert(OP, TTL, 1, "one")]);
	flush(&store);
	apply(&store, &[queue_remove(OP, TTL, 9)]);

	let queue = store.resident.operator_queues().snapshot(OP, TTL);
	assert_eq!(queue.entries(), 1);
	assert_eq!(queued(&store, OP, TTL, 1).as_deref(), Some("one"));
	assert!(!store.resident.operator_queues().pending(), "an absent remove must not mark the queue for flush");
}

#[test]
fn dropping_an_operator_empties_its_queues_and_spares_the_others() {
	// A dropped operator whose queue entries survive fires timers for a flow that no longer exists.
	let (store, _guard) = store_fixture();
	apply(
		&store,
		&[
			queue_insert(OP, TTL, 1, "one"),
			queue_insert(OP, AGE_OUT, 2, "two"),
			queue_insert(OTHER, TTL, 1, "other"),
		],
	);

	store.drop_operator(OP).unwrap();

	assert!(store.resident.operator_queues().snapshot(OP, TTL).is_empty());
	assert!(store.resident.operator_queues().snapshot(OP, AGE_OUT).is_empty());
	assert_eq!(queued(&store, OTHER, TTL, 1).as_deref(), Some("other"));
	let probes = [(OP, queue_key(TTL, 1)), (OP, queue_key(AGE_OUT, 2)), (OTHER, queue_key(TTL, 1))];
	assert_eq!(store.state_exists(&probes).unwrap(), vec![false, false, true]);
}

#[test]
fn an_operator_holding_only_queue_entries_is_listed_until_its_last_entry_leaves() {
	// An unlisted queue-only operator escapes the orphan sweep, so its timers fire for a flow that is gone.
	let (store, _guard) = store_fixture();
	apply(&store, &[queue_insert(OTHER, TTL, 1, "other"), queue_insert(OTHER, AGE_OUT, 2, "two")]);

	assert_eq!(store.stored_operators().unwrap(), vec![OTHER], "a queue entry alone makes an operator stored");

	apply(&store, &[queue_remove(OTHER, TTL, 1)]);
	assert_eq!(store.stored_operators().unwrap(), vec![OTHER], "one entry left keeps it listed");

	apply(&store, &[queue_remove(OTHER, AGE_OUT, 2)]);
	assert_eq!(
		store.stored_operators().unwrap(),
		Vec::<OperatorId>::new(),
		"an operator with empty queues holds nothing"
	);
}

#[test]
fn a_dropped_queue_only_operator_is_no_longer_listed() {
	// A listed operator after its drop makes the orphan sweep drop it again on every pass.
	let (store, _guard) = store_fixture();
	apply(&store, &[queue_insert(OP, TTL, 1, "one"), queue_insert(OTHER, TTL, 1, "other")]);

	store.drop_operator(OP).unwrap();

	assert_eq!(store.stored_operators().unwrap(), vec![OTHER]);
}

struct CountedMeasure {
	calls: AtomicU64,
}

impl PersistentHooks for CountedMeasure {
	fn on_measure(&self, _operator: OperatorId) -> Result<(), StoreOperatorError> {
		self.calls.fetch_add(1, Ordering::SeqCst);
		Ok(())
	}
}

fn counted_store(hook: Arc<CountedMeasure>) -> StandardOperatorStore {
	let clock = Clock::testing();
	let actor_system = ActorSystem::testing(clock);
	StandardOperatorStore::new(OperatorStoreConfig {
		resident: Default::default(),
		persistent: Some(OperatorPersistentConfig::opened(PersistentTier::testing(hook))),
		range: Some(OperatorRangeConfig::testing()),
		spawner: actor_system.spawner(),
	})
}

#[test]
fn existence_of_queue_keys_is_answered_by_the_queue_store_without_a_persistent_read() {
	// A queue probe that falls to sqlite is the boundary spike source; a wrong answer misclassifies the write.
	let hook = Arc::new(CountedMeasure {
		calls: AtomicU64::new(0),
	});
	let store = counted_store(hook.clone());
	apply(&store, &[queue_insert(OP, TTL, 1, "one"), queue_insert(OP, TTL, 2, "two")]);
	apply(&store, &[queue_remove(OP, TTL, 2)]);
	flush(&store);

	let probes = [
		(OP, queue_key(TTL, 1)),
		(OP, queue_key(TTL, 2)),
		(OP, queue_key(TTL, 3)),
		(OP, queue_key(AGE_OUT, 1)),
	];
	let existed = store.state_exists(&probes).unwrap();

	assert_eq!(existed, vec![true, false, false, false]);
	assert_eq!(hook.calls.load(Ordering::SeqCst), 0, "a queue probe must never reach the persistent tier");
}

#[test]
#[should_panic(expected = "outside the root group")]
fn a_queue_write_outside_the_root_group_panics() {
	// The queue store keys by suffix alone, so a grouped queue key would silently collide with the root one.
	let (store, _guard) = store_fixture();
	let grouped = OperatorStateKey::inner_encoded(group(), TTL, suffix(TTL, 1));
	apply(
		&store,
		&[OperatorWrite::Insert {
			operator: OP,
			key: grouped,
			post: row("grouped"),
		}],
	);
}
