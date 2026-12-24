// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::mpsc, time::Duration};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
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

use super::{
	CellScan, ForgetScan, RowScan, Scan, Scanner,
	scan::{scan_cells, scan_groups},
};
use crate::commit::tests::sqlite_store;

const OP: OperatorId = OperatorId(1);
const OTHER: OperatorId = OperatorId(2);
const ANSWER_WITHIN: Duration = Duration::from_secs(5);

fn group(n: u128) -> GroupId {
	GroupId::hashed(Hash128(n))
}

fn data(group: GroupId, name: &[u8]) -> GroupStateKey {
	managed_key_in(group, name).expect("a fixture id fits the keyspace").into()
}

fn cell(pair: GroupId, slot: u8) -> GroupStateKey {
	OperatorStateKey::inner_encoded(pair, KeyspaceId::GUEST_WINDOW_CELL, [slot; 16])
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

#[test]
fn a_cut_cell_scan_names_only_whole_pairs() {
	// Naming the cut pair would count its unread cells as gone, so they would never be deleted.
	let engine = TestEngine::new();
	let (store, _guard) = sqlite_store(&engine.inner().spawner());
	let pairs = [group(1), group(2), group(3)];
	let keys: Vec<GroupStateKey> = pairs.iter().flat_map(|pair| (0..3).map(|slot| cell(*pair, slot))).collect();
	store_rows(&store, 1, OP, &keys);

	let cut = scan_cells(&store, OP, &pairs, 4).unwrap();
	assert_eq!(cut.cells.len(), 1, "three rows fill one pair, the fourth only starts the next");
	assert_eq!(cut.cells[0].rows.len(), 3, "a named pair must come with every cell it has");

	assert!(scan_cells(&store, OP, &pairs, 2).is_err(), "a scan that finishes no pair must fail, not loop");

	let full = scan_cells(&store, OP, &[group(1), group(9)], 100).unwrap();
	let mut rows: Vec<usize> = full.cells.iter().map(|cell| cell.rows.len()).collect();
	rows.sort_unstable();
	assert_eq!(rows, [0, 3], "a pair with no cell left must be named with no rows");
}

#[test]
fn one_scanner_answers_a_forget_a_row_and_a_cell_scan() {
	// Fails when a kind is dropped or read under another kind's rules: that queue would never shrink again.
	let engine = TestEngine::new();
	let engine = engine.inner();
	let operators = engine.operator_state();
	store_rows(&operators, 1, OP, &[data(group(1), b"a"), cell(group(1), 0)]);
	let scanner = engine.spawner().spawn_maintenance("one-scanner", Scanner::new(engine.clone()));
	let (forgot, forget_answer) = mpsc::channel();
	let (rows, row_answer) = mpsc::channel();
	let (cells, cell_answer) = mpsc::channel();

	let asked = [
		Scan::Forget(ForgetScan {
			operator: OP,
			groups: vec![group(1)],
			reply: Box::new(move |outcome| forgot.send(outcome).unwrap()),
		}),
		Scan::Row(RowScan {
			keys: Vec::new(),
			reply: Box::new(move |outcome| rows.send(outcome).unwrap()),
		}),
		Scan::Cell(CellScan {
			operator: OP,
			groups: vec![group(1)],
			reply: Box::new(move |outcome| cells.send(outcome).unwrap()),
		}),
	];
	for scan in asked {
		assert!(scanner.actor_ref().send(scan).is_ok());
	}

	let forgot = forget_answer.recv_timeout(ANSWER_WITHIN).expect("the forget scan is answered").unwrap();
	assert_eq!(forgot.rows.len(), 2, "a forget scan must name every row of the group");
	assert!(row_answer.recv_timeout(ANSWER_WITHIN).expect("the row scan is answered").unwrap().is_empty());
	let cells = cell_answer.recv_timeout(ANSWER_WITHIN).expect("the cell scan is answered").unwrap();
	assert_eq!(cells.cells[0].rows.len(), 1, "a cell scan must read cells only");
}
