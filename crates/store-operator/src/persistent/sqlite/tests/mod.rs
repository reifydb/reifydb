// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod joined;

use std::{mem::forget, ops::Bound};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				due::{CustomManagedLatest, CustomManagedLatestKey},
				extremum::{Extremum, ExtremumSuffix},
				join::{JoinLeft, JoinRight},
				operator_queue::OPERATOR_QUEUES,
			},
			state::{
				GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask,
				range::ranges_of,
			},
			traits::Keyspace,
		},
		typed::direction::{Asc, Desc, KeyBytes},
	},
	state::typed::typed_key,
};
use reifydb_runtime::shutdown::Shutdown;
use reifydb_sqlite::{SqliteConfig, pool::ReadPool};
use reifydb_store_api::operator::{
	error::StoreOperatorError,
	types::{OperatorBatch, Scan, StagedWrite},
};
use reifydb_value::{util::hash::Hash128, value::row_number::RowNumber};
use rusqlite::{Connection, params};

use crate::{
	persistent::sqlite::{SqlitePersistent, operator_queue::table},
	types::FlushBatch,
};

pub(crate) const OP: OperatorId = OperatorId(1);

pub(crate) const NEIGHBOUR: OperatorId = OperatorId(2);

pub(crate) fn open() -> SqlitePersistent {
	let conn = Connection::open_in_memory().expect("an in memory sqlite database must open");
	SqlitePersistent::with_connections(conn, ReadPool::new(Vec::new()))
}

pub(crate) fn group(n: u128) -> GroupId {
	GroupId::hashed(Hash128(n))
}

pub(crate) fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

pub(crate) fn left(group: GroupId, n: u64) -> GroupStateKey {
	typed_key::<JoinLeft>(group, &Asc(RowNumber(n)))
}

pub(crate) fn right(group: GroupId, n: u64) -> GroupStateKey {
	typed_key::<JoinRight>(group, &Asc(RowNumber(n)))
}

pub(crate) fn extremum(group: GroupId, value: &[u8]) -> GroupStateKey {
	typed_key::<Extremum>(
		group,
		&ExtremumSuffix {
			slot: Asc(0),
			value: Asc(
				KeyBytes::new(value.to_vec()).expect("a test extremum value must not lead with 0xFF")
			),
		},
	)
}

pub(crate) fn latest(of: GroupId) -> GroupStateKey {
	typed_key::<CustomManagedLatest>(
		GroupId::ROOT,
		&CustomManagedLatestKey {
			group: Desc(of),
		},
	)
}

pub(crate) fn flush(store: &SqlitePersistent, writes: Vec<(OperatorId, GroupStateKey, StagedWrite)>) {
	let mut batch = FlushBatch::default();
	batch.writes = writes;
	store.flush_batch(&batch);
}

pub(crate) fn set(store: &SqlitePersistent, operator: OperatorId, key: &GroupStateKey, body: &str) {
	flush(store, vec![(operator, key.clone(), StagedWrite::Set(row(body)))]);
}

pub(crate) fn remove(store: &SqlitePersistent, operator: OperatorId, key: &GroupStateKey) {
	flush(store, vec![(operator, key.clone(), StagedWrite::Remove)]);
}

pub(crate) fn get(store: &SqlitePersistent, operator: OperatorId, key: &GroupStateKey) -> Option<Vec<u8>> {
	store.get(operator, &[key.as_encoded()]).unwrap().pop().flatten().map(|row| row.as_slice().to_vec())
}

pub(crate) fn scan(store: &SqlitePersistent, operator: OperatorId) -> Vec<(EncodedKey, Vec<u8>)> {
	let batch = store.ranges_batch(operator, &[EncodedKeyRange::all()], None, u64::MAX, Scan::Forward).unwrap();
	assert!(!batch.has_more, "an unlimited scan must never report more rows");
	pairs(batch)
}

pub(crate) fn keys(store: &SqlitePersistent, operator: OperatorId) -> Vec<EncodedKey> {
	scan(store, operator).into_iter().map(|(key, _)| key).collect()
}

pub(crate) fn pairs(batch: OperatorBatch) -> Vec<(EncodedKey, Vec<u8>)> {
	batch.items.into_iter().map(|(key, row)| (key.into_encoded(), row.as_slice().to_vec())).collect()
}

pub(crate) fn with_conn<T>(store: &SqlitePersistent, check: impl FnOnce(&Connection) -> T) -> T {
	let guard = store.inner.conn.lock();
	check(guard.as_ref().expect("the store must be open"))
}

fn sorted(mut keys: Vec<EncodedKey>) -> Vec<EncodedKey> {
	keys.sort();
	keys
}

fn seeded() -> (SqlitePersistent, Vec<EncodedKey>) {
	let store = open();
	let mut writes = Vec::new();
	let mut written = Vec::new();
	for g in [3, 5, 8] {
		for n in [1, 2, 3] {
			for key in [left(group(g), n), right(group(g), n)] {
				written.push(key.as_encoded().clone());
				writes.push((OP, key, StagedWrite::Set(row("seeded"))));
			}
		}
	}
	writes.push((NEIGHBOUR, left(group(3), 1), StagedWrite::Set(row("neighbour"))));
	flush(&store, writes);
	(store, sorted(written))
}

fn walk(store: &SqlitePersistent, ranges: &[EncodedKeyRange], page: u64, scan: Scan) -> Vec<EncodedKey> {
	let mut out: Vec<EncodedKey> = Vec::new();
	let mut after: Option<EncodedKey> = None;
	for _ in 0..1_000 {
		let batch = store.ranges_batch(OP, ranges, after.as_ref(), page, scan).unwrap();
		assert!(batch.items.len() as u64 <= page, "a page must never exceed its limit");
		let more = batch.has_more;
		let keys: Vec<EncodedKey> = batch.items.into_iter().map(|(key, _)| key.into_encoded()).collect();
		after = keys.last().cloned().or(after);
		out.extend(keys);
		if !more {
			return out;
		}
	}
	panic!("paging never ran dry: a cursor that serves its own key again loops forever");
}

#[test]
fn a_backward_scan_is_the_exact_reverse_of_a_forward_scan() {
	// The last-row iterator reads backward; a backward scan that misorders or drops a row breaks every "latest"
	// read.
	let (store, written) = seeded();
	let forward = walk(&store, &[EncodedKeyRange::all()], 1_000, Scan::Forward);
	let mut backward = walk(&store, &[EncodedKeyRange::all()], 1_000, Scan::Backward);
	assert_eq!(forward, written, "forward must serve every row of the operator in encoded order");
	backward.reverse();
	assert_eq!(backward, forward, "backward must serve the same rows in exactly the opposite order");
}

#[test]
fn paging_with_an_exclusive_cursor_never_skips_or_repeats_a_row_in_either_direction() {
	// Every page size from one row to past the end must stitch back to the one-shot scan, or a cursor is off by
	// one.
	let (store, written) = seeded();
	let mut reversed = written.clone();
	reversed.reverse();
	for page in 1..=(written.len() as u64 + 1) {
		assert_eq!(
			walk(&store, &[EncodedKeyRange::all()], page, Scan::Forward),
			written,
			"forward page {page}"
		);
		assert_eq!(
			walk(&store, &[EncodedKeyRange::all()], page, Scan::Backward),
			reversed,
			"backward page {page}"
		);
	}
}

#[test]
fn the_cursor_key_itself_is_never_served_again() {
	let (store, written) = seeded();
	let at = &written[4];
	let forward = store.ranges_batch(OP, &[EncodedKeyRange::all()], Some(at), 1, Scan::Forward).unwrap();
	let backward = store.ranges_batch(OP, &[EncodedKeyRange::all()], Some(at), 1, Scan::Backward).unwrap();
	assert_eq!(forward.items[0].0.as_encoded(), &written[5], "forward must resume strictly after the cursor");
	assert_eq!(backward.items[0].0.as_encoded(), &written[3], "backward must resume strictly before the cursor");
}

#[test]
fn a_range_keeps_its_included_and_excluded_bounds_and_its_limit_reports_more() {
	let (store, written) = seeded();
	let included = EncodedKeyRange::new(Bound::Included(written[2].clone()), Bound::Included(written[6].clone()));
	let excluded = EncodedKeyRange::new(Bound::Excluded(written[2].clone()), Bound::Excluded(written[6].clone()));

	let all_in = store.ranges_batch(OP, &[included.clone()], None, 100, Scan::Forward).unwrap();
	let all_out = store.ranges_batch(OP, &[excluded], None, 100, Scan::Forward).unwrap();
	let cut = store.ranges_batch(OP, &[included], None, 2, Scan::Backward).unwrap();

	let keys =
		|batch: &OperatorBatch| batch.items.iter().map(|(key, _)| key.as_encoded().clone()).collect::<Vec<_>>();
	assert_eq!(keys(&all_in), written[2..=6].to_vec());
	assert!(!all_in.has_more, "a range served whole must not report more");
	assert_eq!(keys(&all_out), written[3..6].to_vec());
	assert_eq!(keys(&cut), vec![written[6].clone(), written[5].clone()], "backward starts at the included end");
	assert!(cut.has_more, "a page cut by its limit must report more");
}

#[test]
fn overlapping_and_unsorted_ranges_serve_each_row_once_in_key_order() {
	// Callers hand in ranges in any order; serving them as given would repeat a row or break the cursor order.
	let (store, written) = seeded();
	let late = EncodedKeyRange::new(Bound::Included(written[8].clone()), Bound::Unbounded);
	let early = EncodedKeyRange::new(Bound::Unbounded, Bound::Included(written[10].clone()));
	let ranges = [late, early];
	for page in [1, 3, 100] {
		assert_eq!(walk(&store, &ranges, page, Scan::Forward), written, "forward page {page}");
		let mut backward = walk(&store, &ranges, page, Scan::Backward);
		backward.reverse();
		assert_eq!(backward, written, "backward page {page}");
	}
}

#[test]
fn one_operator_never_reads_another_operators_rows() {
	let (store, written) = seeded();
	let neighbour = keys(&store, NEIGHBOUR);
	assert_eq!(neighbour, vec![left(group(3), 1).into_encoded()]);
	assert_eq!(keys(&store, OP), written, "the neighbour's row must not leak into this operator's scan");
	assert_eq!(get(&store, OperatorId(9), &left(group(3), 1)), None, "an operator with no rows reads empty");
	assert!(store
		.ranges_batch(OperatorId(9), &[EncodedKeyRange::all()], None, 10, Scan::Forward)
		.unwrap()
		.items
		.is_empty());
}

#[test]
fn a_group_page_serves_only_the_masked_keyspaces_of_the_named_groups_in_encoded_order() {
	// Extremum and JoinRight sit on either side of JoinLeft, so one span over the mask would leak the JoinLeft
	// rows.
	let store = open();
	let named = [group(5), group(3)];
	let mut writes = Vec::new();
	for g in [group(3), group(5), group(8)] {
		for key in [left(g, 1), right(g, 1), right(g, 2), extremum(g, b"a"), extremum(g, b"a\x00")] {
			writes.push((OP, key, StagedWrite::Set(row("seeded"))));
		}
	}
	writes.push((OP, latest(group(3)), StagedWrite::Set(row("root"))));
	flush(&store, writes);

	let mask = KeyspaceMask::of([KeyspaceId::EXTREMUM, KeyspaceId::JOIN_RIGHT]);
	let page = pairs(store.ranges_batch(OP, &ranges_of(&named, mask), None, 100, Scan::Forward).unwrap());
	let served: Vec<EncodedKey> = page.into_iter().map(|(key, _)| key).collect();

	let expected = sorted(named
		.iter()
		.flat_map(|g| [right(*g, 1), right(*g, 2), extremum(*g, b"a"), extremum(*g, b"a\x00")])
		.map(GroupStateKey::into_encoded)
		.collect());
	assert_eq!(served, expected, "only the masked keyspaces of the named groups, in encoded key order");
	let order: Vec<(GroupId, KeyspaceId)> = served
		.iter()
		.map(|key| {
			let (group, keyspace, _) = OperatorStateKey::decode_inner(key.as_slice()).unwrap();
			(group, keyspace)
		})
		.collect();
	let mut groups: Vec<GroupId> = order.iter().map(|(group, _)| *group).collect();
	groups.dedup();
	assert_eq!(groups.len(), 2, "each group's rows must be contiguous: {order:?}");
	let first: Vec<KeyspaceId> = order[..4].iter().map(|(_, keyspace)| *keyspace).collect();
	let (high, low) = (KeyspaceId::JOIN_RIGHT, KeyspaceId::EXTREMUM);
	assert_eq!(first, vec![high, high, low, low], "the higher keyspace id sorts first within a group");
}

#[test]
fn a_group_page_with_no_groups_or_an_empty_mask_serves_nothing() {
	let (store, _) = seeded();
	assert!(ranges_of(&[], KeyspaceMask::all()).is_empty());
	assert!(ranges_of(&[group(3)], KeyspaceMask::default()).is_empty());
	let empty = store.ranges_batch(OP, &[], None, 10, Scan::Forward).unwrap();
	assert!(empty.items.is_empty() && !empty.has_more);
}

#[test]
fn a_root_only_keyspace_row_is_served_only_when_the_root_group_is_named() {
	let store = open();
	set(&store, OP, &latest(group(3)), "root");
	set(&store, OP, &left(group(3), 1), "grouped");

	let of = |groups: &[GroupId]| keys_in(&store, &ranges_of(groups, KeyspaceMask::all()));
	assert_eq!(of(&[group(3)]), vec![left(group(3), 1).into_encoded()]);
	assert_eq!(of(&[GroupId::ROOT]), vec![latest(group(3)).into_encoded()]);
}

fn keys_in(store: &SqlitePersistent, ranges: &[EncodedKeyRange]) -> Vec<EncodedKey> {
	pairs(store.ranges_batch(OP, ranges, None, 100, Scan::Forward).unwrap())
		.into_iter()
		.map(|(key, _)| key)
		.collect()
}

#[test]
fn a_second_write_to_one_key_replaces_it_and_a_remove_leaves_its_neighbours() {
	let store = open();
	set(&store, OP, &left(group(3), 1), "first");
	set(&store, OP, &left(group(3), 1), "second");
	set(&store, OP, &left(group(3), 2), "neighbour");
	assert_eq!(scan(&store, OP).len(), 2, "a rewrite must replace the row, not add one");
	assert_eq!(get(&store, OP, &left(group(3), 1)).as_deref(), Some(row("second").as_slice()));

	remove(&store, OP, &left(group(3), 1));

	assert_eq!(get(&store, OP, &left(group(3), 1)), None);
	assert_eq!(get(&store, OP, &left(group(3), 2)).as_deref(), Some(row("neighbour").as_slice()));
}

#[test]
fn the_last_write_to_a_key_inside_one_flush_wins() {
	// Sets and removes are batched apart; applying them out of order would resurrect a removed row.
	let store = open();
	let key = left(group(3), 1);
	flush(
		&store,
		vec![
			(OP, key.clone(), StagedWrite::Set(row("old"))),
			(OP, key.clone(), StagedWrite::Remove),
			(OP, right(group(3), 1), StagedWrite::Remove),
			(OP, right(group(3), 1), StagedWrite::Set(row("new"))),
		],
	);
	assert_eq!(get(&store, OP, &key), None, "a remove after a set in one flush must delete the row");
	assert_eq!(get(&store, OP, &right(group(3), 1)).as_deref(), Some(row("new").as_slice()));
}

#[test]
fn a_point_read_answers_each_key_in_place_including_repeats_and_misses() {
	let store = open();
	set(&store, OP, &left(group(3), 1), "one");
	set(&store, OP, &left(group(3), 2), "two");
	let probes = [left(group(3), 2), left(group(3), 9), left(group(3), 1), left(group(3), 2)];
	let refs: Vec<&EncodedKey> = probes.iter().map(GroupStateKey::as_encoded).collect();

	let rows: Vec<Option<Vec<u8>>> =
		store.get(OP, &refs).unwrap().into_iter().map(|row| row.map(|row| row.as_slice().to_vec())).collect();
	let exists = store.state_exists(OP, &refs).unwrap();

	let two = Some(row("two").as_slice().to_vec());
	assert_eq!(rows, vec![two.clone(), None, Some(row("one").as_slice().to_vec()), two]);
	assert_eq!(exists, vec![true, false, true, true]);
}

#[test]
fn a_point_read_with_a_suffix_of_the_wrong_width_fails_instead_of_answering_absent() {
	let store = open();
	set(&store, OP, &left(group(3), 1), "one");
	let short = OperatorStateKey::inner_encoded(group(3), JoinLeft::ID, [1u8, 2]);
	let error = store.get(OP, &[short.as_encoded()]).unwrap_err();
	assert!(matches!(error, StoreOperatorError::SuffixWidth { .. }), "{error:?}");
}

#[test]
fn rows_and_their_operators_survive_a_reopen() {
	let (config, _guard) = SqliteConfig::in_memory();
	let first = SqlitePersistent::new(config.clone());
	set(&first, OP, &left(group(3), 1), "kept");
	set(&first, NEIGHBOUR, &extremum(group(5), b"z"), "kept");
	first.shutdown().unwrap();

	let second = SqlitePersistent::new(config);

	assert_eq!(get(&second, OP, &left(group(3), 1)).as_deref(), Some(row("kept").as_slice()));
	assert_eq!(keys(&second, NEIGHBOUR), vec![extremum(group(5), b"z").into_encoded()]);
	assert_eq!(second.occupied_operators().unwrap(), vec![OP, NEIGHBOUR]);
}

#[test]
fn only_operators_still_holding_rows_are_listed() {
	let store = open();
	set(&store, NEIGHBOUR, &left(group(3), 1), "left");
	set(&store, OP, &left(group(3), 1), "left");
	assert_eq!(store.occupied_operators().unwrap(), vec![OP, NEIGHBOUR]);
	remove(&store, OP, &left(group(3), 1));
	assert_eq!(store.occupied_operators().unwrap(), vec![NEIGHBOUR]);
}

#[test]
fn operator_queue_rows_never_list_an_operator_as_holding_state() {
	// Queue rows live in their own tables; listing their operator would keep a dropped operator alive.
	let store = open();
	with_conn(&store, |conn| {
		for spec in OPERATOR_QUEUES.iter() {
			conn.execute(
				&format!(
					r#"INSERT INTO "{}" ("operator", "key", "row") VALUES (?1, ?2, ?3)"#,
					table(spec)
				),
				params![7i64, vec![1u8], vec![2u8]],
			)
			.unwrap();
		}
	});
	assert!(store.occupied_operators().unwrap().is_empty());
}

#[test]
fn a_failed_sqlite_close_fails_the_operator_store_shutdown() {
	let store = open();
	with_conn(&store, |conn| forget(conn.prepare("SELECT 1").unwrap()));
	assert!(store.shutdown().is_err(), "a busy connection must fail the shutdown");
}
