// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod buffered_disk;
mod cache;
mod filter;
mod memory_only;
mod merge;
mod operator_queue;
mod pin;
mod walk;

use std::{
	cmp::Reverse,
	collections::BTreeMap,
	num::NonZeroU64,
	sync::{
		Arc, Condvar, Mutex, OnceLock,
		atomic::{AtomicBool, AtomicU64, Ordering},
		mpsc::channel,
	},
	thread::{JoinHandle, spawn},
	time::Duration,
};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
		store::{RowLimit, WalkStep},
	},
	key::{
		bound::TaggedKeyBoundRange,
		operator::state::{
			GroupStateKey, KeyspaceId, OperatorStateKey,
			group::GroupId,
			mask::KeyspaceMask,
			range::{group_range, keyspace_range},
		},
	},
	metrics::scan::{PageRequests, StoredRowsRead},
};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_testing::keyspace::state_key;
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128};
use reifydb_wal::lsn::Lsn;

use crate::{
	api::{Checkpoints, Flush, StateRead, StateWrite},
	config::{BufferLimits, OperatorPersistentConfig},
	flush::FlushProbe,
	persistent::{
		Page, PersistentTier,
		testing::{PersistentHooks, ReadOutcome},
	},
	store::{buffered_disk::BufferedDiskOperatorStore, tests::buffered_disk::buffered_disk},
	types::{OperatorWrite, Scan},
};

const FLOW_A: FlowId = FlowId(1);
const FLOW_B: FlowId = FlowId(2);

const OP: OperatorId = OperatorId(1);
const KEYSPACE: KeyspaceId = KeyspaceId::JOIN_LEFT;
const SWEEP_BUDGET: u64 = 1024;
const FORGET_KEYSPACE: KeyspaceId = KeyspaceId::JOIN_ROW_FORGET;

fn store_fixture() -> (BufferedDiskOperatorStore, SqliteTempPathGuard) {
	store_fixture_with(BufferLimits::default())
}

fn store_fixture_with(limits: BufferLimits) -> (BufferedDiskOperatorStore, SqliteTempPathGuard) {
	buffered_disk(limits, FlushProbe::Off, OperatorPersistentConfig::opened)
}

fn flush(store: &BufferedDiskOperatorStore) {
	store.flush_all();
}

fn flush_once_interlock() -> CheckpointInterlock {
	let fired = AtomicBool::new(false);
	Box::new(move |store| {
		if fired.swap(true, Ordering::SeqCst) {
			return;
		}
		flush(store);
	})
}

fn group() -> GroupId {
	GroupId::hashed(Hash128(7))
}

fn key(suffix: u8) -> EncodedKey {
	state_key(group(), KEYSPACE, suffix as u64)
}

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn body(row: &EncodedPodRow) -> String {
	String::from_utf8(row.body().to_vec()).expect("test bodies are utf8")
}

fn all() -> TaggedKeyBoundRange {
	keyspace_range(OP, group(), KEYSPACE)
}

fn insert(suffix: u8, value: &str) -> OperatorWrite {
	OperatorWrite::Insert {
		operator: OP,
		key: GroupStateKey::bound_unchecked(key(suffix)),
		post: row(value),
	}
}

fn remove(suffix: u8) -> OperatorWrite {
	OperatorWrite::Remove {
		operator: OP,
		key: GroupStateKey::bound_unchecked(key(suffix)),
	}
}

fn last(store: &BufferedDiskOperatorStore) -> Option<(u8, String)> {
	store.state_last_iter(all())
		.next()
		.map(|entry| entry.unwrap())
		.map(|(key, row)| (key.as_slice()[key.as_slice().len() - 1], body(&row)))
}

fn sweep_group(id: u128) -> GroupId {
	GroupId::hashed(Hash128(id))
}

fn sweep_key(group: GroupId, keyspace: KeyspaceId, suffix: u64) -> EncodedKey {
	state_key(group, keyspace, suffix)
}

fn sweep_insert(group: GroupId, keyspace: KeyspaceId, suffix: u64, value: &str) -> OperatorWrite {
	OperatorWrite::Insert {
		operator: OP,
		key: GroupStateKey::bound_unchecked(sweep_key(group, keyspace, suffix)),
		post: row(value),
	}
}

fn seed_groups(store: &BufferedDiskOperatorStore, groups: &[GroupId]) {
	let mut writes = Vec::new();
	for group in groups {
		for keyspace in [KeyspaceId::JOIN_LEFT, KeyspaceId::JOIN_RIGHT] {
			for suffix in [1u64, 2] {
				writes.push(sweep_insert(*group, keyspace, suffix, "seeded"));
			}
		}
	}
	store.apply_batch_with_checkpoints(&writes, &[], &[], &[], Some(next_lsn())).unwrap();
}

fn encoded_order(groups: &[GroupId]) -> Vec<GroupId> {
	let mut ordered = groups.to_vec();
	ordered.sort_by_key(|group| Reverse(*group.as_bytes()));
	ordered
}

fn per_group_pages(store: &BufferedDiskOperatorStore, groups: &[GroupId]) -> Vec<(GroupStateKey, String)> {
	let mut out = Vec::new();
	for group in encoded_order(groups) {
		out.extend(store
			.pages(group_range(OP, group), RowLimit::new(NonZeroU64::new(SWEEP_BUDGET).unwrap()))
			.unwrap()
			.items
			.into_iter()
			.map(|(key, value)| (key, body(&value))));
	}
	out
}

fn group_page(store: &BufferedDiskOperatorStore, groups: &[GroupId]) -> Vec<(GroupStateKey, String)> {
	store.group_pages(OP, groups, RowLimit::new(NonZeroU64::new(SWEEP_BUDGET).unwrap()), KeyspaceMask::all())
		.unwrap()
		.items
		.into_iter()
		.map(|(key, value)| (key, body(&value)))
		.collect()
}

#[test]
fn a_group_page_answers_with_exactly_the_union_of_the_per_group_range_batches() {
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
	seed_groups(&store, &groups);
	flush(&store);

	let expected = per_group_pages(&store, &groups);

	assert_eq!(group_page(&store, &groups), expected);
	assert_eq!(expected.len(), 12, "three groups each hold two rows in two keyspaces");
}

#[test]
fn a_group_page_answers_with_rows_that_never_reached_the_persistent_tier() {
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22)];
	seed_groups(&store, &groups);

	assert_eq!(group_page(&store, &groups), per_group_pages(&store, &groups));
	assert_eq!(group_page(&store, &groups).len(), 8);
}

#[test]
fn a_group_page_hides_a_buffered_tombstone_over_a_durable_row() {
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22)];
	seed_groups(&store, &groups);
	flush(&store);

	let doomed = sweep_key(groups[0], KeyspaceId::JOIN_LEFT, 1);
	store.apply_batch_with_checkpoints(
		&[OperatorWrite::Remove {
			operator: OP,
			key: GroupStateKey::bound_unchecked(doomed.clone()),
		}],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	)
	.unwrap();

	let swept = group_page(&store, &groups);

	assert_eq!(swept, per_group_pages(&store, &groups));
	assert!(!swept.iter().any(|(key, _)| key.as_encoded() == &doomed));
	assert_eq!(swept.len(), 7);
}

#[test]
fn a_group_page_finds_rows_in_every_keyspace_an_operator_wrote_before_and_after_a_flush() {
	// The caller's mask is the only keyspace filter, so a mask lost on the way to sqlite must drop flushed rows.
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22)];
	let keyspaces =
		[KeyspaceId::JOIN_LEFT, KeyspaceId::JOIN_RIGHT, KeyspaceId::JOIN_ROW_FORGET, KeyspaceId::ACCUMULATOR];
	let mut writes = Vec::new();
	for group in groups {
		for keyspace in keyspaces {
			writes.push(sweep_insert(group, keyspace, 0, "written"));
		}
	}
	store.apply_batch_with_checkpoints(&writes, &[], &[], &[], Some(next_lsn())).unwrap();

	let expected: Vec<EncodedKey> = encoded_order(&groups)
		.into_iter()
		.flat_map(|group| {
			let mut keys: Vec<EncodedKey> =
				keyspaces.iter().map(|keyspace| sweep_key(group, *keyspace, 0)).collect();
			keys.sort();
			keys
		})
		.collect();
	let keys_of = |store: &BufferedDiskOperatorStore| -> Vec<EncodedKey> {
		group_page(store, &groups).into_iter().map(|(key, _)| key.into_encoded()).collect()
	};

	assert_eq!(keys_of(&store), expected, "every keyspace is read while its rows are still buffered");
	flush(&store);
	let stored: Vec<KeyspaceId> = stored_keys(&store).into_iter().map(|(keyspace, _)| keyspace).collect();
	let mut written = keyspaces.to_vec();
	written.sort();
	assert_eq!(stored, written, "every keyspace must reach sqlite, otherwise the stored read is never exercised");
	assert_eq!(keys_of(&store), expected, "every keyspace is read once its rows live only in sqlite");
}

#[test]
fn a_group_page_never_answers_with_a_group_outside_the_set() {
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
	seed_groups(&store, &groups);
	flush(&store);

	let asked = [groups[0], groups[2]];
	let swept = group_page(&store, &asked);

	assert_eq!(swept, per_group_pages(&store, &asked));
	assert_eq!(swept.len(), 8);
}

#[test]
fn a_group_page_reports_more_work_when_the_budget_cuts_the_set_short() {
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22)];
	seed_groups(&store, &groups);
	flush(&store);

	let batch = store
		.group_pages(OP, &groups, RowLimit::new(NonZeroU64::new(3).unwrap()), KeyspaceMask::all())
		.unwrap();

	assert_eq!(batch.items.len(), 3);
	assert!(batch.has_more);
	let full = group_page(&store, &groups);
	assert_eq!(batch.items.into_iter().map(|(key, value)| (key, body(&value))).collect::<Vec<_>>(), full[..3]);
}

struct FlushAfterFirstPage {
	store: OnceLock<BufferedDiskOperatorStore>,
	flusher: Mutex<Option<JoinHandle<()>>>,
	settled_inside: AtomicBool,
}

impl FlushAfterFirstPage {
	fn new() -> Arc<Self> {
		Arc::new(Self {
			store: OnceLock::new(),
			flusher: Mutex::new(None),
			settled_inside: AtomicBool::new(false),
		})
	}

	fn arm(&self, store: &BufferedDiskOperatorStore) {
		let _ = self.store.set(store.clone());
	}

	fn settled_inside_the_read(&self) -> bool {
		self.flusher.lock().unwrap().take().expect("the flush must start inside the read").join().unwrap();
		self.settled_inside.load(Ordering::SeqCst)
	}
}

impl PersistentHooks for FlushAfterFirstPage {
	fn on_page(&self, _operator: OperatorId, _len: usize) -> ReadOutcome {
		let mut flusher = self.flusher.lock().unwrap();
		if let Some(store) = self.store.get()
			&& flusher.is_none()
		{
			let store = store.clone();
			let (done, finished) = channel();
			*flusher = Some(spawn(move || {
				store.flush_all();
				let _ = done.send(());
			}));
			let settled = finished.recv_timeout(Duration::from_millis(200)).is_ok();
			self.settled_inside.store(settled, Ordering::SeqCst);
		}
		ReadOutcome::Clean
	}
}

fn hooked_store(hooks: Arc<dyn PersistentHooks>) -> (BufferedDiskOperatorStore, SqliteTempPathGuard) {
	buffered_disk(BufferLimits::default(), FlushProbe::Off, |_| {
		OperatorPersistentConfig::opened(PersistentTier::testing(hooks))
	})
}

#[test]
fn a_group_page_keeps_every_row_when_a_flush_lands_between_its_persistent_pages() {
	// A flush settling between two sqlite pages drops buffered rows the next page cannot see yet.
	let hook = FlushAfterFirstPage::new();
	let (store, _guard) = hooked_store(hook.clone());
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33), sweep_group(44)];
	seed_groups(&store, &groups);
	flush(&store);
	let doomed: Vec<OperatorWrite> = per_group_pages(&store, &groups)
		.into_iter()
		.take(2)
		.map(|(key, _)| OperatorWrite::Remove {
			operator: OP,
			key,
		})
		.collect();
	store.apply_batch_with_checkpoints(&doomed, &[], &[], &[], Some(next_lsn())).unwrap();
	let expected = per_group_pages(&store, &groups);
	assert_eq!(expected.len(), 14, "four groups of four rows less the two buffered deletes");
	hook.arm(&store);

	let batch = store
		.group_pages(OP, &groups, RowLimit::new(NonZeroU64::new(4).unwrap()), KeyspaceMask::all())
		.unwrap();

	assert!(!hook.settled_inside_the_read(), "a flush settled while a group page was mid-read");
	assert!(batch.has_more, "four of fourteen rows must leave more work");
	assert_eq!(batch.items.into_iter().map(|(key, value)| (key, body(&value))).collect::<Vec<_>>(), expected[..4]);
	assert_eq!(group_page(&store, &groups), expected, "the settled flush must leave the same rows readable");
}

#[test]
fn a_buffered_tombstone_hides_the_durable_row_it_deleted_from_the_last_read() {
	let (store, _guard) = store_fixture();

	store.apply_batch_with_checkpoints(&[insert(1, "low"), insert(2, "high")], &[], &[], &[], Some(next_lsn()))
		.unwrap();
	flush(&store);
	assert_eq!(last(&store), Some((2, "high".to_string())), "both rows must start out durable");

	store.apply_batch_with_checkpoints(&[remove(2)], &[], &[], &[], Some(next_lsn())).unwrap();

	assert_eq!(
		last(&store),
		Some((1, "low".to_string())),
		"the buffered tombstone on the greatest key must fall through to the next durable row below it"
	);
}

#[test]
fn a_range_whose_every_durable_row_is_buffered_away_reads_as_empty_not_as_the_lowest_row() {
	let (store, _guard) = store_fixture();

	store.apply_batch_with_checkpoints(
		&[insert(1, "low"), insert(2, "mid"), insert(3, "high")],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	)
	.unwrap();
	flush(&store);

	store.apply_batch_with_checkpoints(&[remove(3), remove(2), remove(1)], &[], &[], &[], Some(next_lsn()))
		.unwrap();

	assert_eq!(last(&store), None, "a range holding only tombstones has no last row");
}

#[test]
fn a_buffered_row_above_the_durable_tail_wins_the_last_read() {
	let (store, _guard) = store_fixture();

	store.apply_batch_with_checkpoints(&[insert(1, "low")], &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	store.apply_batch_with_checkpoints(&[insert(2, "buffered")], &[], &[], &[], Some(next_lsn())).unwrap();

	assert_eq!(
		last(&store),
		Some((2, "buffered".to_string())),
		"an unflushed row above the durable tail is the last row in range"
	);
}

#[test]
fn a_flush_between_the_two_tier_reads_cannot_hide_a_buffered_checkpoint_delete() {
	let (store, _guard) = store_fixture();

	store.checkpoint_set(FLOW_A, checkpoint_at(10)).unwrap();
	store.checkpoint_set(FLOW_B, checkpoint_at(20)).unwrap();
	flush(&store);
	assert_eq!(store.checkpoint_list().unwrap(), vec![FLOW_A, FLOW_B], "both checkpoints must start out durable");

	store.checkpoint_remove(FLOW_A).unwrap();
	store.attach_checkpoint_interlock(flush_once_interlock());

	assert_eq!(
		store.checkpoint_list().unwrap(),
		vec![FLOW_B],
		"the delete is buffered and the interlock flushes it mid-merge; reading the persistent tier first \
		 would see the pre-flush row for flow A and then find an already-drained buffer, resurrecting a \
		 checkpoint the caller deleted"
	);
}

#[test]
fn a_flush_between_the_two_tier_reads_cannot_raise_the_lowest_checkpoint_over_a_buffered_checkpoint() {
	let (store, _guard) = store_fixture();

	store.checkpoint_set(FLOW_A, checkpoint_at(100)).unwrap();
	flush(&store);
	assert_eq!(
		store.lowest_checkpoint().unwrap(),
		Some(CommitVersion(100)),
		"the durable checkpoint sets the lowest checkpoint"
	);

	store.checkpoint_set(FLOW_B, checkpoint_at(50)).unwrap();
	store.attach_checkpoint_interlock(flush_once_interlock());

	assert_eq!(
		store.lowest_checkpoint().unwrap(),
		Some(CommitVersion(50)),
		"the lower checkpoint is buffered and the interlock flushes it mid-merge; reading the persistent \
		 tier first would miss it in both reads and leave the lowest checkpoint at 100, over a checkpoint at 50"
	);
}

#[test]
fn a_checkpoint_merge_without_an_interlock_is_unaffected() {
	let (store, _guard) = store_fixture();

	store.checkpoint_set(FLOW_A, checkpoint_at(10)).unwrap();
	store.checkpoint_set(FLOW_B, checkpoint_at(20)).unwrap();
	flush(&store);
	store.checkpoint_remove(FLOW_A).unwrap();

	assert_eq!(store.checkpoint_list().unwrap(), vec![FLOW_B], "a buffered delete must mask the durable row");
	assert_eq!(
		store.lowest_checkpoint().unwrap(),
		Some(CommitVersion(10)),
		"the lowest checkpoint must hold at the durable version of a flow whose delete is still buffered, because a \
		 crash loses the buffer and sends that flow back to 10; raising the lowest checkpoint to 20 would let gc \
		 collect the versions the restart needs"
	);
}

fn forget_group() -> GroupId {
	GroupId::hashed(Hash128(91))
}

fn forget_range() -> TaggedKeyBoundRange {
	keyspace_range(OP, forget_group(), FORGET_KEYSPACE)
}

fn forget_remove(suffix: u64) -> OperatorWrite {
	let key = GroupStateKey::bound_unchecked(sweep_key(forget_group(), FORGET_KEYSPACE, suffix));
	OperatorWrite::Remove {
		operator: OP,
		key,
	}
}

fn tombstone_wall(store: &BufferedDiskOperatorStore, dead: u64) {
	let armed: Vec<OperatorWrite> =
		(0..dead).map(|suffix| sweep_insert(forget_group(), FORGET_KEYSPACE, suffix, "armed")).collect();
	store.apply_batch_with_checkpoints(&armed, &[], &[], &[], Some(next_lsn())).unwrap();
	flush(store);

	let freed: Vec<OperatorWrite> = (0..dead).map(|suffix| forget_remove(suffix)).collect();
	store.apply_batch_with_checkpoints(&freed, &[], &[], &[], Some(next_lsn())).unwrap();
}

fn probe(store: &BufferedDiskOperatorStore, batch_size: u64) -> (u64, usize) {
	let before = PageRequests::sample();
	let size = NonZeroU64::new(batch_size).unwrap();
	let batch = store.pages(forget_range(), RowLimit::new(size)).unwrap();
	(before.since(), batch.items.len())
}

#[test]
fn an_emptiness_probe_crosses_a_tombstone_wall_in_pages_not_in_handfuls() {
	let dead = 4096;
	let (store, _guard) = store_fixture_with(BufferLimits {
		dirty_bytes: ByteSize::from_mib(16),
		dirty_entries: dead * 2,
	});
	tombstone_wall(&store, dead);

	let (pages_at_one, items_at_one) = probe(&store, 1);
	let (pages_at_max, items_at_max) = probe(&store, 1024);

	assert_eq!(items_at_one, 0, "every entry in the group is a tombstone, so the probe answers empty");
	assert_eq!(items_at_max, 0, "the page size must not change the answer, only the cost of reaching it");
	assert!(
		pages_at_one > pages_at_max * 8,
		"a narrow page must cost an order of magnitude more store re-entries than a full one to cross \
		 the same {dead} tombstones: {pages_at_one} against {pages_at_max}"
	);
	assert!(pages_at_max < 32, "a full page must cross the wall in a handful of requests, not {pages_at_max}");
}

fn lookup(store: &BufferedDiskOperatorStore, step: u64) -> (u64, u64, usize) {
	let step = WalkStep::new(NonZeroU64::new(step).unwrap());
	let pages = PageRequests::sample();
	let rows = StoredRowsRead::sample();
	let found = store.walk(forget_range(), step).take(1).map(|item| item.unwrap()).count();
	(pages.since(), rows.since(), found)
}

#[test]
fn a_lookup_for_one_row_never_reads_a_page_of_live_stored_rows() {
	let (store, _guard) = store_fixture();
	let live: Vec<OperatorWrite> =
		(0..4096).map(|suffix| sweep_insert(forget_group(), FORGET_KEYSPACE, suffix, "armed")).collect();
	store.apply_batch_with_checkpoints(&live, &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);

	let (_, rows, items) = lookup(&store, 1024);

	assert_eq!(items, 1, "the lookup must return the first live row");
	assert!(rows <= 5, "a lookup for one row over a live head must read a handful of rows, not {rows}");
}

#[test]
fn a_wider_walk_step_crosses_a_tombstone_wall_in_fewer_requests_for_the_same_lookup() {
	let dead = 4096;
	let (store, _guard) = store_fixture_with(BufferLimits {
		dirty_bytes: ByteSize::from_mib(16),
		dirty_entries: dead * 2,
	});
	tombstone_wall(&store, dead);

	let (narrow, _, narrow_items) = lookup(&store, 1);
	let (wide, _, wide_items) = lookup(&store, 1024);

	assert_eq!((narrow_items, wide_items), (0, 0), "the walk step must not change the answer");
	assert!(wide * 4 <= narrow, "a step of 1,024 asked {wide} times, a step of 1 asked {narrow} times");
}

#[test]
fn a_range_read_that_drains_the_stored_layer_never_asks_it_again() {
	let (store, _guard) = store_fixture();
	store.apply_batch_with_checkpoints(&[insert(1, "a")], &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);

	let before = PageRequests::sample();
	let batch = store.pages(all(), RowLimit::new(NonZeroU64::new(8).unwrap())).unwrap();

	assert_eq!(batch.items.len(), 1, "the one stored row must be read");
	assert_eq!(before.since(), 2, "one buffer page and one stored page must answer a range holding one row");
}

#[test]
fn a_range_read_keeps_asking_the_stored_layer_while_it_holds_more() {
	let (store, _guard) = store_fixture();
	let stored: Vec<OperatorWrite> = (1..=6).map(|suffix| insert(suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	let hidden: Vec<OperatorWrite> = (1..=3).map(|suffix| remove(suffix)).collect();
	store.apply_batch_with_checkpoints(&hidden, &[], &[], &[], Some(next_lsn())).unwrap();

	let batch = store.pages(all(), RowLimit::new(NonZeroU64::new(2).unwrap())).unwrap();

	let first = batch.items.first().expect("the rows behind the hidden page must be read");
	assert_eq!(first.0.as_encoded(), &key(4), "the first live row must follow the three hidden ones");
}

fn checkpoint_at(version: u64) -> FlowCheckpoint {
	FlowCheckpoint {
		version: CommitVersion(version),
		lsn: Lsn::new(version + 1_000),
	}
}

fn stored_keys(store: &BufferedDiskOperatorStore) -> Vec<(KeyspaceId, Vec<EncodedKey>)> {
	// Groups every durable key of the operator by keyspace, so a stray row in any table shows up in the compare.
	let stored = Page::ranges_batch(&store.persistent, OP, &[EncodedKeyRange::all()], None, 1_024, Scan::Forward)
		.unwrap();
	assert!(!stored.has_more, "the durable scan must fit one batch, otherwise the compare misses rows");
	let mut by_keyspace: BTreeMap<KeyspaceId, Vec<EncodedKey>> = BTreeMap::new();
	for (key, _) in stored.items {
		let (_, keyspace, _) = OperatorStateKey::decode_inner(key.as_slice()).expect("a stored key decodes");
		by_keyspace.entry(keyspace).or_default().push(key.into_encoded());
	}
	by_keyspace.into_iter().collect()
}

#[test]
fn a_forgotten_group_leaves_the_rows_as_if_it_was_never_written() {
	let survivor = sweep_group(1);
	let doomed = sweep_group(2);
	let (expected, _guard) = store_fixture();
	seed_groups(&expected, &[survivor]);
	flush(&expected);

	let (store, _store_guard) = store_fixture();
	seed_groups(&store, &[survivor, doomed]);
	flush(&store);
	store.apply_batch_with_checkpoints(&[], &[], &[], &[(OP, doomed)], Some(next_lsn())).unwrap();
	flush(&store);

	let kept = stored_keys(&expected);
	assert!(!kept.is_empty(), "precondition: the surviving group must be on disk");
	assert_eq!(stored_keys(&store), kept, "disk must hold exactly the surviving group");
	for (keyspace, _) in &kept {
		let range = || keyspace_range(OP, doomed, *keyspace);
		let step = WalkStep::new(NonZeroU64::new(64).unwrap());
		assert_eq!(store.walk(range(), step).count(), 0, "no read may find a row of the forgotten group");
	}
}

#[test]
fn a_forget_replayed_after_its_flush_leaves_the_disk_as_one_forget_does() {
	// Boot replays every record above the floor; a second forget must change nothing and must not fail.
	let survivor = sweep_group(1);
	let doomed = sweep_group(2);
	let (once, _once_guard) = store_fixture();
	seed_groups(&once, &[survivor, doomed]);
	flush(&once);
	once.apply_batch_with_checkpoints(&[], &[], &[], &[(OP, doomed)], Some(next_lsn())).unwrap();
	flush(&once);

	let (twice, _twice_guard) = store_fixture();
	seed_groups(&twice, &[survivor, doomed]);
	flush(&twice);
	twice.apply_batch_with_checkpoints(&[], &[], &[], &[(OP, doomed)], Some(next_lsn())).unwrap();
	flush(&twice);
	twice.apply_batch_with_checkpoints(&[], &[], &[], &[(OP, doomed)], Some(next_lsn())).unwrap();
	flush(&twice);

	assert_eq!(stored_keys(&twice), stored_keys(&once));
	assert!(!stored_keys(&once).is_empty(), "precondition: the surviving group must be on disk");
}

#[test]
fn a_last_read_keeps_every_buffered_row_when_a_flush_settles_between_its_refills() {
	// A flush that moves buffered rows to sqlite after the sqlite page was read must not hide them from the next
	// refill.
	let (store, _guard) = store_fixture_with(BufferLimits {
		dirty_bytes: ByteSize::from_mib(16),
		dirty_entries: 1_000_000,
	});
	let flushed: Vec<OperatorWrite> = (0..=9).map(|suffix| insert(suffix, "flushed")).collect();
	store.apply_batch_with_checkpoints(&flushed, &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	let buffered: Vec<OperatorWrite> = (10..=139).map(|suffix| insert(suffix, "buffered")).collect();
	store.apply_batch_with_checkpoints(&buffered, &[], &[], &[], Some(next_lsn())).unwrap();

	let mut iter = store.state_last_iter(all());
	let first = iter.next().expect("the range holds rows").unwrap();
	flush(&store);
	let rest: Vec<u8> =
		iter.map(|entry| entry.unwrap().0).map(|key| key.as_slice()[key.as_slice().len() - 1]).collect();

	assert_eq!(first.0.as_slice()[first.0.as_slice().len() - 1], 139, "the greatest buffered key leads the read");
	let expected: Vec<u8> = (0..=138).rev().collect();
	assert_eq!(rest, expected, "rows the flush moved to sqlite went missing from the rest of the read");
}

#[test]
fn a_flush_landing_inside_a_write_loses_none_of_its_removals() {
	let (store, _guard) = store_fixture();
	let rows: Vec<OperatorWrite> = (0..8).map(|suffix| insert(suffix, "v")).collect();
	store.apply_batch_with_checkpoints(&rows, &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	assert_eq!(
		store.walk(all(), WalkStep::new(NonZeroU64::new(1024).unwrap())).map(|item| item.unwrap()).count(),
		8,
		"control: the read claims the range"
	);

	let flusher: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::default();
	let handle = Arc::clone(&flusher);
	store.attach_write_interlock(Box::new(move |store| {
		let store = store.clone();
		let (done, finished) = channel();
		*handle.lock().unwrap() = Some(spawn(move || {
			store.flush_all();
			let _ = done.send(());
		}));
		let _ = finished.recv_timeout(Duration::from_secs(2));
	}));
	let removes: Vec<OperatorWrite> = (0..7).map(|suffix| remove(suffix)).collect();
	store.apply_batch_with_checkpoints(&removes, &[], &[], &[], Some(next_lsn())).unwrap();
	flusher.lock().unwrap().take().expect("the write must reach the hook").join().unwrap();

	assert_eq!(
		store.walk(all(), WalkStep::new(NonZeroU64::new(1024).unwrap())).map(|item| item.unwrap()).count(),
		1,
		"the one live row must still be read"
	);
}

#[test]
fn commits_of_two_operators_apply_at_the_same_time() {
	// without a shared guard every committer waits for every other one, so more shards add no speed.
	let (store, _guard) = store_fixture();
	let inside = Arc::new((Mutex::new(0usize), Condvar::new()));
	let met = Arc::new(AtomicU64::new(0));
	{
		let (inside, met) = (Arc::clone(&inside), Arc::clone(&met));
		store.attach_write_interlock(Box::new(move |_| {
			let (count, changed) = &*inside;
			let mut entered = count.lock().unwrap();
			*entered += 1;
			changed.notify_all();
			let (_entered, wait) = changed
				.wait_timeout_while(entered, Duration::from_secs(2), |count| *count < 2)
				.unwrap();
			if !wait.timed_out() {
				met.fetch_add(1, Ordering::SeqCst);
			}
		}));
	}
	let commits: Vec<JoinHandle<()>> = [OP, OperatorId(2)]
		.into_iter()
		.map(|operator| {
			let store = store.clone();
			spawn(move || {
				let write = OperatorWrite::Insert {
					operator,
					key: GroupStateKey::bound_unchecked(key(1)),
					post: row("v"),
				};
				store.apply_batch_with_checkpoints(&[write], &[], &[], &[], Some(next_lsn())).unwrap();
			})
		})
		.collect();
	for commit in commits {
		commit.join().unwrap();
	}
	assert_eq!(met.load(Ordering::SeqCst), 2, "both commits must be inside the apply together");
}

#[test]
fn a_flush_waits_for_the_commit_that_is_still_applying() {
	// a flush that cuts a running commit stores part of it, and nothing can replay the rest.
	let (store, _guard) = store_fixture();
	let flusher: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::default();
	let overtook = Arc::new(AtomicBool::new(false));
	{
		let (handle, overtook) = (Arc::clone(&flusher), Arc::clone(&overtook));
		store.attach_write_interlock(Box::new(move |store| {
			let store = store.clone();
			let (done, finished) = channel();
			*handle.lock().unwrap() = Some(spawn(move || {
				store.flush_all();
				let _ = done.send(());
			}));
			let finished = finished.recv_timeout(Duration::from_secs(1)).is_ok();
			overtook.store(finished, Ordering::SeqCst);
		}));
	}
	store.apply_batch_with_checkpoints(&[insert(1, "v")], &[], &[], &[], Some(next_lsn())).unwrap();
	flusher.lock().unwrap().take().expect("the write must reach the hook").join().unwrap();

	assert!(!overtook.load(Ordering::SeqCst), "the flush finished while the commit was still applying");
	assert_eq!(stored_keys(&store).len(), 1, "the waiting flush must store the commit once it is done");
}

static LSN: AtomicU64 = AtomicU64::new(0);

pub(crate) fn next_lsn() -> Lsn {
	Lsn::new(LSN.fetch_add(1, Ordering::Relaxed) + 1)
}

/// Entered between the two tier reads of a checkpoint merge, so a test can land a whole flush at the
/// one instant an entry is leaving the buffer and has not yet landed in the persistent tier.
pub(crate) type CheckpointInterlock = Box<dyn Fn(&BufferedDiskOperatorStore) + Send + Sync>;

pub(crate) type CheckpointSlot = OnceLock<CheckpointInterlock>;

impl BufferedDiskOperatorStore {
	pub(crate) fn attach_checkpoint_interlock(&self, interlock: CheckpointInterlock) {
		let _ = self.checkpoint_interlock.set(interlock);
	}

	pub(crate) fn checkpoint_interlock(&self) {
		if let Some(interlock) = self.checkpoint_interlock.get() {
			interlock(self);
		}
	}

	pub(crate) fn attach_write_interlock(&self, interlock: CheckpointInterlock) {
		let _ = self.write_interlock.set(interlock);
	}

	pub(crate) fn write_interlock(&self) {
		if let Some(interlock) = self.write_interlock.get() {
			interlock(self);
		}
	}
}
