// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId},
};
use reifydb_runtime::context::clock::Clock;
use reifydb_store_api::operator::types::StagedWrite;
use reifydb_testing_core::keyspace::state_key;
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128};

use super::{PointCache, admit::ReadGate};
use crate::types::FlushBatch;

const OP: OperatorId = OperatorId(7);
const CACHED: KeyspaceId = KeyspaceId::GUEST_WINDOW_CELL;
const UNCACHED: KeyspaceId = KeyspaceId::JOIN_LEFT;

fn key(keyspace: KeyspaceId, seed: u64) -> GroupStateKey {
	let encoded: EncodedKey = state_key(GroupId::hashed(Hash128(5)), keyspace, seed);
	GroupStateKey::bound_unchecked(encoded)
}

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn body(row: Option<EncodedPodRow>) -> Option<String> {
	row.map(|row| String::from_utf8(row.body().to_vec()).expect("test bodies are utf8"))
}

fn cache(admit_reads: u8) -> PointCache {
	PointCache::new(ByteSize::from_mib(4), admit_reads, Clock::testing())
}

fn persisted(writes: Vec<(GroupStateKey, StagedWrite)>) -> FlushBatch {
	FlushBatch {
		writes: writes.into_iter().map(|(key, write)| (OP, key, write)).collect(),
		..FlushBatch::default()
	}
}

fn read_back(cache: &PointCache, key: &GroupStateKey, value: &str, times: usize) {
	for _ in 0..times {
		let seen = cache.epoch();
		cache.admit_read(OP, key, &row(value), seen);
	}
}

#[test]
fn a_key_is_admitted_exactly_on_its_nth_read_and_not_one_read_earlier() {
	// Admitting before the Nth read lets one-shot keys flood the cache again.
	let gate = ReadGate::new(ByteSize::from_mib(4), 3);
	let probe = key(CACHED, 1);
	assert!(!gate.note_read(OP, probe.as_encoded()), "read 1 of 3 must not admit");
	assert!(!gate.note_read(OP, probe.as_encoded()), "read 2 of 3 must not admit");
	assert!(gate.note_read(OP, probe.as_encoded()), "read 3 of 3 must admit");
}

#[test]
fn admit_reads_of_one_admits_on_the_first_read() {
	// N = 1 is the plain admit-on-read setting and must not need a second read.
	let gate = ReadGate::new(ByteSize::from_mib(4), 1);
	assert!(gate.note_read(OP, key(CACHED, 1).as_encoded()));
}

#[test]
fn reads_of_one_key_never_count_for_another() {
	// A key that inherits another key's reads gets admitted after a single read of its own.
	let gate = ReadGate::new(ByteSize::from_mib(4), 2);
	assert!(!gate.note_read(OP, key(CACHED, 1).as_encoded()));
	assert!(!gate.note_read(OP, key(CACHED, 2).as_encoded()), "key 2 must start from zero");
	assert!(!gate.note_read(OperatorId(8), key(CACHED, 1).as_encoded()), "another operator must start from zero");
}

#[test]
fn a_key_read_long_ago_starts_over_after_the_counters_age() {
	// Without aging a key read twice an hour apart counts like one read twice a second apart.
	let gate = ReadGate::new(ByteSize::from_mib(4), 3);
	let old = key(CACHED, 1);
	assert!(!gate.note_read(OP, old.as_encoded()));
	assert!(!gate.note_read(OP, old.as_encoded()));
	for seed in 0..(gate.width as u64 * 8) {
		gate.note_read(OP, key(CACHED, 1_000_000 + seed).as_encoded());
	}
	assert!(
		!gate.note_read(OP, old.as_encoded()),
		"two reads halved to one, so the next read is the second, not the third"
	);
}

#[test]
fn the_counter_width_follows_the_cache_budget() {
	// One counter column per 2 KiB of budget, rounded up to a power of two, so memory scales with the cache.
	assert_eq!(ReadGate::new(ByteSize::from_mib(32), 2).width, 16_384);
	assert_eq!(ReadGate::new(ByteSize::from_mib(4), 2).width, 2_048);
	assert_eq!(ReadGate::new(ByteSize::from_kib(3), 2).width, 2);
}

#[test]
fn a_persisted_write_never_enters_the_cache_on_its_own() {
	// Write admission is what let one-shot cells push out every key that is read back.
	let cache = cache(2);
	cache.record_persisted(&persisted(vec![(key(CACHED, 1), StagedWrite::Set(row("v1")))]));
	assert_eq!(body(cache.get(OP, &key(CACHED, 1))), None);
}

#[test]
fn a_key_read_back_n_times_is_served_from_the_cache() {
	// The point of the gate: a key read back N times from disk is answered without sqlite after.
	let cache = cache(2);
	let probe = key(CACHED, 1);
	read_back(&cache, &probe, "v1", 1);
	assert_eq!(body(cache.get(OP, &probe)), None, "one read of two must not admit");
	read_back(&cache, &probe, "v1", 1);
	assert_eq!(body(cache.get(OP, &probe)).as_deref(), Some("v1"));
}

#[test]
fn a_persisted_write_replaces_a_row_the_reads_admitted() {
	// A cached row that a write does not replace is served stale until it is evicted.
	let cache = cache(2);
	let probe = key(CACHED, 1);
	read_back(&cache, &probe, "v1", 2);
	cache.record_persisted(&persisted(vec![(probe.clone(), StagedWrite::Set(row("v2")))]));
	assert_eq!(body(cache.get(OP, &probe)).as_deref(), Some("v2"));
}

#[test]
fn a_persisted_remove_drops_a_row_the_reads_admitted() {
	// A removed key left in the cache reads back as a row that no longer exists.
	let cache = cache(2);
	let probe = key(CACHED, 1);
	read_back(&cache, &probe, "v1", 2);
	cache.record_persisted(&persisted(vec![(probe.clone(), StagedWrite::Remove)]));
	assert_eq!(body(cache.get(OP, &probe)), None);
}

#[test]
fn a_persist_between_the_epoch_read_and_the_admission_leaves_no_stale_row() {
	// The reader read v1 from disk before v2 was persisted; admitting v1 after would serve it forever.
	let cache = cache(2);
	let probe = key(CACHED, 1);
	read_back(&cache, &probe, "v1", 1);
	let seen = cache.epoch();
	cache.record_persisted(&persisted(vec![(probe.clone(), StagedWrite::Set(row("v2")))]));
	cache.admit_read(OP, &probe, &row("v1"), seen);
	assert_ne!(
		body(cache.get(OP, &probe)).as_deref(),
		Some("v1"),
		"a row read before a persist must never stay cached"
	);
}

#[test]
fn the_epoch_moves_on_every_persist() {
	// A persist that leaves the epoch alone lets a racing reader keep the row it read before it.
	let cache = cache(2);
	let before = cache.epoch();
	cache.record_persisted(&persisted(vec![(key(CACHED, 1), StagedWrite::Set(row("v1")))]));
	assert!(cache.epoch() > before);
}

#[test]
fn a_key_of_an_uncached_keyspace_is_never_admitted_by_reads() {
	// Reads must not widen the cache past the keyspaces chosen for it.
	let cache = cache(1);
	let probe = key(UNCACHED, 1);
	read_back(&cache, &probe, "v1", 3);
	assert_eq!(body(cache.get(OP, &probe)), None);
}
