// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, range::managed_key_in},
};
use reifydb_store_operator::{
	api::{Flush, StateWrite},
	store::OperatorStore,
	types::OperatorWrite,
};
use reifydb_testing::engine::TestEngine;
use reifydb_value::util::hash::Hash128;
use reifydb_wal::lsn::Lsn;

use super::scan_groups;
use crate::commit::tests::sqlite_store;

const OP: OperatorId = OperatorId(1);
const OTHER: OperatorId = OperatorId(2);

fn group(n: u128) -> GroupId {
	GroupId::hashed(Hash128(n))
}

fn data(group: GroupId, name: &[u8]) -> GroupStateKey {
	managed_key_in(group, name).expect("a fixture id fits the keyspace").into()
}

fn identity(group: GroupId) -> GroupStateKey {
	OperatorStateKey::inner_encoded(group, KeyspaceId::GROUP_ROW_MAPPING, [])
}

fn store_rows(store: &OperatorStore, lsn: u64, operator: OperatorId, keys: &[GroupStateKey]) {
	let writes: Vec<OperatorWrite> = keys
		.iter()
		.map(|key| OperatorWrite::Insert {
			operator,
			key: key.clone(),
			post: EncodedPodRow::new(&[1]),
		})
		.collect();
	store.apply_batch_with_checkpoints(&writes, &[], &[], &[], Some(Lsn::new(lsn))).unwrap();
}

fn sorted(mut keys: Vec<GroupStateKey>) -> Vec<Vec<u8>> {
	keys.sort_by(|a, b| a.as_slice().cmp(b.as_slice()));
	keys.iter().map(|key| key.as_slice().to_vec()).collect()
}

#[test]
fn a_scan_returns_data_and_identity_rows_of_the_named_groups_only() {
	// A missed identity row is orphaned once its group leaves the queue; a foreign row is a wrong delete.
	let engine = TestEngine::new();
	let (store, _guard) = sqlite_store(&engine.inner().spawner());
	store_rows(
		&store,
		1,
		OP,
		&[data(group(1), b"a"), identity(group(1)), data(group(2), b"a"), data(group(3), b"a")],
	);
	store_rows(&store, 2, OTHER, &[data(group(1), b"a")]);
	store.flush_all();
	store_rows(&store, 3, OP, &[data(group(1), b"b")]);

	let scanned = scan_groups(&store, OP, &[group(1), group(3)], 100).unwrap();

	assert_eq!(scanned.operator, OP);
	let keys = scanned.rows.into_iter().map(|(key, _)| key).collect();
	assert_eq!(
		sorted(keys),
		sorted(vec![data(group(1), b"a"), data(group(1), b"b"), identity(group(1)), data(group(3), b"a")])
	);
	let mut whole = scanned.whole;
	whole.sort();
	let mut named = vec![group(1), group(3)];
	named.sort();
	assert_eq!(whole, named);
}

#[test]
fn a_group_with_no_rows_left_counts_as_whole() {
	// Left out, an empty group would stay queued and be scanned again forever.
	let engine = TestEngine::new();
	let (store, _guard) = sqlite_store(&engine.inner().spawner());

	let scanned = scan_groups(&store, OP, &[group(1)], 100).unwrap();

	assert!(scanned.rows.is_empty());
	assert_eq!(scanned.whole, vec![group(1)]);
}

#[test]
fn a_cut_scan_names_only_the_groups_it_read_to_the_end() {
	// Naming a cut group as whole would orphan the rows past the cut.
	let engine = TestEngine::new();
	let (store, _guard) = sqlite_store(&engine.inner().spawner());
	let names: [&[u8]; 3] = [b"a", b"b", b"c"];
	for (lsn, n) in [(1, 1), (2, 2), (3, 3)] {
		let keys: Vec<GroupStateKey> = names.iter().map(|name| data(group(n), name)).collect();
		store_rows(&store, lsn, OP, &keys);
	}

	let scanned = scan_groups(&store, OP, &[group(1), group(2), group(3)], 4).unwrap();

	assert_eq!(scanned.rows.len(), 4, "the limit must hold");
	assert_eq!(scanned.whole.len(), 1, "three rows fill one group, the fourth only starts the next");
	let whole = scanned.whole[0];
	assert_eq!(scanned.rows.iter().filter(|(key, _)| key.group() == Some(whole)).count(), 3);
}

#[test]
fn a_group_larger_than_the_limit_still_returns_rows() {
	// With no rows returned the group never shrinks and blocks every group queued behind it.
	let engine = TestEngine::new();
	let (store, _guard) = sqlite_store(&engine.inner().spawner());
	store_rows(&store, 1, OP, &[data(group(1), b"a"), data(group(1), b"b"), data(group(1), b"c")]);

	let scanned = scan_groups(&store, OP, &[group(1)], 2).unwrap();

	assert_eq!(scanned.rows.len(), 2);
	assert!(scanned.whole.is_empty());
}
