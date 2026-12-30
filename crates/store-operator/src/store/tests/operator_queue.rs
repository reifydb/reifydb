// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{interface::store::WalFloorCheckpoint, wal::lsn::Lsn};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
		state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
	},
	state::row_ttl::{
		address::{BlockRow, RowAddress},
		block::Block,
	},
};
use reifydb_runtime::actor::system::testing::TestingSystem;
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store_api::operator::{
	api::{Flush, StateRead, StateWrite},
	error::StoreOperatorError,
	types::{BufferedState, OperatorWrite},
};
use reifydb_testing_core::keyspace::suffix_bytes;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use super::{OP, flush, group, hooked_store, key, next_lsn, row, store_fixture, stored_keys};
use crate::{
	config::{BufferLimits, OperatorPersistentConfig},
	flush::FlushProbe,
	persistent::testing::PersistentHooks,
	store::{buffered_disk::BufferedDiskOperatorStore, tests::buffered_disk::buffered_disk},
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

fn block(rows: &[u64]) -> EncodedPodRow {
	let due = DateTime::from_order(0);
	let mut rows = rows.iter().map(|row| BlockRow {
		row: RowNumber(*row),
		due,
		partition: None,
		address: RowAddress::Row,
	});
	let mut block = Block::of(due, rows.next().expect("a block holds a row"));
	for row in rows {
		block.put(row);
	}
	block.encode()
}

fn queue_key(queue: KeyspaceId, seed: u64) -> GroupStateKey {
	OperatorStateKey::inner_encoded(GroupId::ROOT, queue, suffix(queue, seed))
}

fn queue_insert(operator: OperatorId, queue: KeyspaceId, seed: u64, post: EncodedPodRow) -> OperatorWrite {
	OperatorWrite::Insert {
		operator,
		key: queue_key(queue, seed),
		post,
	}
}

fn queue_remove(operator: OperatorId, queue: KeyspaceId, seed: u64) -> OperatorWrite {
	OperatorWrite::Remove {
		operator,
		key: queue_key(queue, seed),
	}
}

fn apply(store: &BufferedDiskOperatorStore, writes: &[OperatorWrite]) {
	store.apply_batch_with_checkpoints(writes, &[], &[], &[], Some(next_lsn())).unwrap();
}

fn replay(store: &BufferedDiskOperatorStore, slice: &[(OperatorId, GroupStateKey, Option<EncodedPodRow>)]) {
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
					post: value.clone(),
				},
				(Some(value), false) => OperatorWrite::Insert {
					operator: *operator,
					key: key.clone(),
					post: value.clone(),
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

fn queued(
	store: &BufferedDiskOperatorStore,
	operator: OperatorId,
	queue: KeyspaceId,
	seed: u64,
) -> Option<EncodedPodRow> {
	store.flush.operator_queues().snapshot(operator, queue).get(&suffix(queue, seed)).cloned()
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
			queue_insert(OP, TTL, 3, block(&[3])),
			OperatorWrite::Insert {
				operator: OP,
				key: meta.clone(),
				post: row("meta"),
			},
		],
	);

	assert_eq!(queued(&store, OP, TTL, 3), Some(block(&[3])));
	let queue = queue_key(TTL, 3);
	assert_eq!(store.buffer.lookup(OP, &[queue.as_encoded()]).pop().unwrap(), BufferedState::Absent);
	let found = store.state_get(OP, &[state, meta]).unwrap();
	assert_eq!(found, vec![Some(row("state")), Some(row("meta"))]);

	flush(&store);
	assert!(
		!stored_keys(&store).iter().any(|(keyspace, _)| *keyspace == TTL),
		"a flushed queue key must not land in the typed state tables"
	);
	assert_eq!(queued(&store, OP, TTL, 3), Some(block(&[3])));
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

fn floored_store() -> (BufferedDiskOperatorStore, (TestingSystem, SqliteTempPathGuard)) {
	// Without a commit log floor attached the flush never writes a saved lsn, so applied would be invisible.
	buffered_disk(BufferLimits::default(), FlushProbe::Off, |tier| {
		OperatorPersistentConfig::opened_with_checkpoint(tier, Arc::new(SilentFloor))
	})
}

#[test]
fn a_queue_only_batch_still_moves_the_saved_lsn() {
	// If a queue-only commit does not move applied, the flush floor stays behind it and a restart replays it
	// forever.
	let (store, _guard) = floored_store();
	let lsn = next_lsn();
	store.apply_batch_with_checkpoints(&[queue_insert(OP, TTL, 1, block(&[1]))], &[], &[], &[], Some(lsn)).unwrap();

	flush(&store);

	assert_eq!(store.saved_lsn().unwrap(), Some(lsn));
}

#[test]
fn replaying_the_same_queue_slice_twice_leaves_the_same_queue() {
	// Boot replays slices the loaded snapshot already holds; a replay that is not idempotent doubles or loses
	// entries.
	let (store, _guard) = store_fixture();
	let slice = [
		(OP, queue_key(TTL, 1), Some(block(&[1]))),
		(OP, queue_key(TTL, 2), Some(block(&[2]))),
		(OP, queue_key(TTL, 1), None),
		(OP, queue_key(AGE_OUT, 5), Some(row("five"))),
	];
	replay(&store, &slice);
	let ttl = store.flush.operator_queues().snapshot(OP, TTL);
	let age_out = store.flush.operator_queues().snapshot(OP, AGE_OUT);

	replay(&store, &slice);

	let again = store.flush.operator_queues().snapshot(OP, TTL);
	assert_eq!((again.entries(), again.bytes()), (ttl.entries(), ttl.bytes()));
	assert_eq!((again.entries(), again.bytes()), (1, ttl.bytes()));
	assert_eq!(queued(&store, OP, TTL, 1), None);
	assert_eq!(queued(&store, OP, TTL, 2), Some(block(&[2])));
	let age_again = store.flush.operator_queues().snapshot(OP, AGE_OUT);
	assert_eq!((age_again.entries(), age_again.bytes()), (age_out.entries(), age_out.bytes()));
}

#[test]
fn removing_an_absent_queue_key_is_a_no_op() {
	// A replayed remove of a key the snapshot never held must neither fail nor touch the live entries.
	let (store, _guard) = store_fixture();
	apply(&store, &[queue_remove(OP, TTL, 9)]);
	assert!(store.flush.operator_queues().snapshot(OP, TTL).is_empty());

	apply(&store, &[queue_insert(OP, TTL, 1, block(&[1]))]);
	flush(&store);
	apply(&store, &[queue_remove(OP, TTL, 9)]);

	let queue = store.flush.operator_queues().snapshot(OP, TTL);
	assert_eq!(queue.entries(), 1);
	assert_eq!(queued(&store, OP, TTL, 1), Some(block(&[1])));
	assert!(!store.flush.operator_queues().pending(), "an absent remove must not mark the queue for flush");
}

#[test]
fn dropping_an_operator_empties_its_queues_and_spares_the_others() {
	// A dropped operator whose queue entries survive fires timers for a flow that no longer exists.
	let (store, _guard) = store_fixture();
	apply(
		&store,
		&[
			queue_insert(OP, TTL, 1, block(&[1])),
			queue_insert(OP, AGE_OUT, 2, row("two")),
			queue_insert(OTHER, TTL, 1, block(&[1])),
		],
	);

	store.drop_operator(OP).unwrap();

	assert!(store.flush.operator_queues().snapshot(OP, TTL).is_empty());
	assert!(store.flush.operator_queues().snapshot(OP, AGE_OUT).is_empty());
	assert_eq!(queued(&store, OTHER, TTL, 1), Some(block(&[1])));
	let probes = [(OP, queue_key(TTL, 1)), (OP, queue_key(AGE_OUT, 2)), (OTHER, queue_key(TTL, 1))];
	assert_eq!(store.state_exists(&probes).unwrap(), vec![false, false, true]);
}

#[test]
fn an_operator_holding_only_queue_entries_is_listed_until_its_last_entry_leaves() {
	// An unlisted queue-only operator escapes the orphan sweep, so its timers fire for a flow that is gone.
	let (store, _guard) = store_fixture();
	apply(&store, &[queue_insert(OTHER, TTL, 1, block(&[1])), queue_insert(OTHER, AGE_OUT, 2, row("two"))]);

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
	apply(&store, &[queue_insert(OP, TTL, 1, block(&[1])), queue_insert(OTHER, TTL, 1, block(&[1]))]);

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

#[test]
fn existence_of_queue_keys_is_answered_by_the_queue_store_without_a_persistent_read() {
	// A queue probe that falls to sqlite is the boundary spike source; a wrong answer misclassifies the write.
	let hook = Arc::new(CountedMeasure {
		calls: AtomicU64::new(0),
	});
	let (store, _guard) = hooked_store(hook.clone());
	apply(&store, &[queue_insert(OP, TTL, 1, block(&[1])), queue_insert(OP, TTL, 2, block(&[2]))]);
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
