// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, ops::Bound, ptr::null_mut};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				KEYSPACES,
				join::{JoinLeft, JoinLeftKey, JoinRight, JoinRightKey},
				ringbuffer::{RingbufferNextRow, RingbufferNextRowKey},
				timer::TimerWheel,
			},
			state::{KeyspaceId, group::GroupId},
			traits::Keyspace,
		},
		typed::{
			direction::{Asc, Desc},
			range::KeyRange,
		},
	},
};
use reifydb_value::{util::hash::Hash128, value::row_number::RowNumber};
use rusqlite::{
	Connection,
	ffi::{SQLITE_STMTSTATUS_REPREPARE, sqlite3_next_stmt, sqlite3_stmt_status},
};

use super::{
	SqlKey, create_table, keys_after as conn_keys_after, last as conn_last, range as conn_range, range_in, table_of,
};
use crate::persistent::sqlite::{
	SqlitePersistent,
	registry::TableRegistry,
	tests::{census, encode, get, keys_after, last, open, range, remove_one, scan, set_one, with_conn},
};

fn group(id: u128) -> GroupId {
	GroupId::hashed(Hash128(id))
}

fn left(group_id: u128, row: u64) -> JoinLeftKey {
	JoinLeftKey {
		group: Desc(group(group_id)),
		row: Asc(RowNumber(row)),
	}
}

fn right(group_id: u128, row: u64) -> JoinRightKey {
	JoinRightKey {
		group: Desc(group(group_id)),
		row: Asc(RowNumber(row)),
	}
}

#[test]
fn every_keyspace_gets_a_table_and_no_two_share_a_name() {
	let conn = Connection::open_in_memory().unwrap();
	let mut seen = HashSet::new();
	for spec in KEYSPACES {
		let table = table_of(spec.name, OperatorId(1));
		assert!(seen.insert(table.clone()), "{} reuses the table name {table}", spec.name);
		conn.execute_batch(&create_table(spec, OperatorId(1))).unwrap();
	}

	let mut every: Vec<KeyspaceId> = KEYSPACES.iter().map(|spec| spec.id).collect();
	every.sort_unstable();
	assert_eq!(TableRegistry::load(&conn).mask(OperatorId(1)).held(), every);
}

#[test]
fn the_primary_key_carries_every_column_in_order_and_never_a_direction_keyword() {
	let ddl = create_table(KEYSPACES.iter().find(|spec| spec.name == "JOIN_LEFT").unwrap(), OperatorId(1));
	assert!(ddl.contains(r#"PRIMARY KEY ("group", "row")"#), "{ddl}");
	assert!(!ddl.contains("DESC"), "{ddl}");
	assert!(!ddl.contains(" ASC"), "{ddl}");
	assert!(ddl.contains(r#""group" BLOB NOT NULL"#), "{ddl}");
	assert!(ddl.contains(r#""row" BLOB NOT NULL"#), "{ddl}");
	assert!(ddl.contains("WITHOUT ROWID"), "{ddl}");
}

#[test]
fn a_descending_column_is_stored_as_the_complement_of_its_ascending_bytes() {
	let store = open();
	let root = JoinLeftKey {
		group: Desc(GroupId::ROOT),
		row: Asc(RowNumber(0)),
	};
	set_one::<JoinLeft>(&store, OperatorId(1), &root, b"x");
	let (group, row): (Vec<u8>, Vec<u8>) = with_conn(&store, |conn| {
		conn.query_row(r#"SELECT "group", "row" FROM "operator_join_left_1""#, [], |r| {
			Ok((r.get(0).unwrap(), r.get(1).unwrap()))
		})
		.unwrap()
	});
	assert_eq!(group, vec![0xFF; GroupId::WIDTH], "Desc<GroupId> of the minimum must store as all ones");
	assert_eq!(row, vec![0x00; 8], "Asc<RowNumber> of zero must store unchanged");
	assert_eq!(scan::<JoinLeft>(&store, OperatorId(1))[0].0, root);
}

#[test]
#[should_panic(expected = "operator state read failed")]
fn a_state_row_that_cannot_be_read_stops_instead_of_reading_as_a_missing_key() {
	let store = open();
	let key = left(7, 1);
	set_one::<JoinLeft>(&store, OperatorId(1), &key, b"payload");
	with_conn(&store, |conn| conn.execute(r#"UPDATE "operator_join_left_1" SET "bytes" = 12345"#, []).unwrap());

	get::<JoinLeft>(&store, OperatorId(1), &key);
}

#[test]
#[should_panic(expected = "operator state payload is not a blob")]
fn a_payload_that_is_not_a_blob_stops_the_sizes_read_instead_of_counting_its_text() {
	let store = open();
	let key = left(7, 1);
	set_one::<JoinLeft>(&store, OperatorId(1), &key, b"payload");
	with_conn(&store, |conn| conn.execute(r#"UPDATE "operator_join_left_1" SET "bytes" = 12345"#, []).unwrap());

	store.state_sizes(OperatorId(1), &[encode::<JoinLeft>(&key).as_encoded()]).unwrap();
}

#[test]
#[should_panic(expected = "operator state payload is not a blob")]
fn a_payload_that_is_not_a_blob_stops_the_census_instead_of_counting_its_text() {
	let store = open();
	let key = left(7, 1);
	set_one::<JoinLeft>(&store, OperatorId(1), &key, b"payload");
	with_conn(&store, |conn| conn.execute(r#"UPDATE "operator_join_left_1" SET "bytes" = 12345"#, []).unwrap());

	store.census().unwrap();
}

#[test]
fn a_typed_key_survives_a_write_and_a_read_back() {
	let store = open();
	let key = left(u128::MAX - 7, 41);
	set_one::<JoinLeft>(&store, OperatorId(3), &key, b"payload");
	assert_eq!(get::<JoinLeft>(&store, OperatorId(3), &key).as_deref(), Some(b"payload".as_slice()));
}

#[test]
fn a_scan_returns_the_rows_in_the_order_the_key_type_orders_them() {
	let store = open();
	let mut keys = vec![left(5, 2), left(1, 9), left(5, 1), left(9, 3), left(1, 0)];
	for key in &keys {
		set_one::<JoinLeft>(&store, OperatorId(1), key, b"x");
	}
	let scanned: Vec<JoinLeftKey> = scan::<JoinLeft>(&store, OperatorId(1)).into_iter().map(|(k, _)| k).collect();
	keys.sort();
	assert_eq!(scanned, keys);
}

#[test]
fn one_operator_never_reads_another_operators_rows() {
	let store = open();
	let key = left(4, 4);
	set_one::<JoinLeft>(&store, OperatorId(1), &key, b"mine");
	set_one::<JoinLeft>(&store, OperatorId(2), &key, b"yours");
	assert_eq!(get::<JoinLeft>(&store, OperatorId(1), &key).as_deref(), Some(b"mine".as_slice()));
	assert_eq!(scan::<JoinLeft>(&store, OperatorId(2)).len(), 1);
}

#[test]
fn a_second_write_to_one_key_replaces_it_rather_than_duplicating_it() {
	let store = open();
	let key = left(2, 2);
	set_one::<JoinLeft>(&store, OperatorId(1), &key, b"first");
	set_one::<JoinLeft>(&store, OperatorId(1), &key, b"second");
	assert_eq!(scan::<JoinLeft>(&store, OperatorId(1)).len(), 1);
	assert_eq!(get::<JoinLeft>(&store, OperatorId(1), &key).as_deref(), Some(b"second".as_slice()));
}

#[test]
fn a_removed_key_is_gone_and_its_neighbours_are_not() {
	let store = open();
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1), b"a");
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 2), b"b");
	remove_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1));
	assert_eq!(get::<JoinLeft>(&store, OperatorId(1), &left(1, 1)), None);
	assert_eq!(get::<JoinLeft>(&store, OperatorId(1), &left(1, 2)).as_deref(), Some(b"b".as_slice()));
}

fn seeded() -> SqlitePersistent {
	let store = open();
	for group in [1u128, 2] {
		for row in 0u64..4 {
			set_one::<JoinLeft>(&store, OperatorId(1), &left(group, row), &[group as u8, row as u8]);
		}
	}
	set_one::<JoinLeft>(&store, OperatorId(2), &left(1, 0), b"other");
	store
}

fn served(rows: Vec<(JoinLeftKey, Vec<u8>)>) -> Vec<(GroupId, u64)> {
	rows.into_iter().map(|(key, _)| (key.group.0, key.row.0.0)).collect()
}

fn expected<const N: usize>(pairs: [(u128, u64); N]) -> Vec<(GroupId, u64)> {
	pairs.into_iter().map(|(id, row)| (group(id), row)).collect()
}

#[test]
fn a_bounded_range_serves_the_keys_between_its_bounds_in_key_order() {
	let store = seeded();
	let all = served(range::<JoinLeft>(
		&store,
		OperatorId(1),
		&KeyRange::new(Bound::Unbounded, Bound::Unbounded),
		100,
	));
	assert_eq!(all, expected([(2, 0), (2, 1), (2, 2), (2, 3), (1, 0), (1, 1), (1, 2), (1, 3)]));
}

#[test]
fn an_included_start_serves_its_own_key_and_an_excluded_one_skips_it() {
	let store = seeded();
	let included = served(range::<JoinLeft>(
		&store,
		OperatorId(1),
		&KeyRange::new(Bound::Included(left(2, 2)), Bound::Unbounded),
		100,
	));
	assert_eq!(included, expected([(2, 2), (2, 3), (1, 0), (1, 1), (1, 2), (1, 3)]));
	let excluded = served(range::<JoinLeft>(
		&store,
		OperatorId(1),
		&KeyRange::new(Bound::Excluded(left(2, 2)), Bound::Unbounded),
		100,
	));
	assert_eq!(excluded, expected([(2, 3), (1, 0), (1, 1), (1, 2), (1, 3)]));
}

#[test]
fn an_end_bound_stops_the_range_and_excluded_drops_the_last_key() {
	let store = seeded();
	let included = served(range::<JoinLeft>(
		&store,
		OperatorId(1),
		&KeyRange::new(Bound::Unbounded, Bound::Included(left(2, 2))),
		100,
	));
	assert_eq!(included, expected([(2, 0), (2, 1), (2, 2)]));
	let excluded = served(range::<JoinLeft>(
		&store,
		OperatorId(1),
		&KeyRange::new(Bound::Unbounded, Bound::Excluded(left(2, 2))),
		100,
	));
	assert_eq!(excluded, expected([(2, 0), (2, 1)]));
}

#[test]
fn a_range_bounded_on_both_sides_compares_the_whole_key_not_its_leading_column() {
	let store = seeded();
	let inside = served(range::<JoinLeft>(
		&store,
		OperatorId(1),
		&KeyRange::new(Bound::Included(left(2, 2)), Bound::Excluded(left(1, 1))),
		100,
	));
	assert_eq!(inside, expected([(2, 2), (2, 3), (1, 0)]));
}

#[test]
fn a_range_stops_at_its_limit_and_never_crosses_into_another_operator() {
	let store = seeded();
	let paged =
		served(range::<JoinLeft>(&store, OperatorId(1), &KeyRange::new(Bound::Unbounded, Bound::Unbounded), 3));
	assert_eq!(paged, expected([(2, 0), (2, 1), (2, 2)]));
	let other = served(range::<JoinLeft>(
		&store,
		OperatorId(2),
		&KeyRange::new(Bound::Unbounded, Bound::Unbounded),
		100,
	));
	assert_eq!(other, expected([(1, 0)]));
}

#[test]
fn last_serves_the_tail_of_the_range_in_reverse_key_order() {
	let store = seeded();
	let tail =
		served(last::<JoinLeft>(&store, OperatorId(1), &KeyRange::new(Bound::Unbounded, Bound::Unbounded), 3));
	assert_eq!(tail, expected([(1, 3), (1, 2), (1, 1)]));
	let bounded = served(last::<JoinLeft>(
		&store,
		OperatorId(1),
		&KeyRange::new(Bound::Unbounded, Bound::Excluded(left(1, 1))),
		2,
	));
	assert_eq!(bounded, expected([(1, 0), (2, 3)]));
}

#[test]
fn the_census_counts_each_operators_rows_and_payload_bytes() {
	let store = open();
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1), b"aaa");
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 2), b"bb");
	set_one::<JoinLeft>(&store, OperatorId(2), &left(1, 1), b"c");
	let mut counted = census::<JoinLeft>(&store);
	counted.sort_by_key(|(operator, _, _)| operator.0);
	assert_eq!(counted, vec![(OperatorId(1), 2, 5), (OperatorId(2), 1, 1)]);
}

#[test]
fn a_removed_key_leaves_the_census() {
	let store = open();
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1), b"aaa");
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 2), b"bb");
	remove_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1));
	assert_eq!(census::<JoinLeft>(&store), vec![(OperatorId(1), 1, 2)]);
}

#[test]
fn overwriting_a_key_moves_its_bytes_without_counting_it_twice() {
	let store = open();
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1), b"aaaaa");
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1), b"b");
	assert_eq!(census::<JoinLeft>(&store), vec![(OperatorId(1), 1, 1)]);
}

#[test]
fn an_empty_keyspace_reports_no_rows_rather_than_a_zero_row() {
	let store = open();
	assert_eq!(census::<JoinLeft>(&store), vec![]);
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1), b"a");
	remove_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1));
	assert_eq!(census::<JoinLeft>(&store), vec![]);
}

#[test]
fn one_keyspaces_census_never_sees_another_keyspaces_rows() {
	let store = open();
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1), b"aaaa");
	set_one::<JoinRight>(&store, OperatorId(1), &right(1, 1), b"bb");
	assert_eq!(census::<JoinLeft>(&store), vec![(OperatorId(1), 1, 4)]);
	assert_eq!(census::<JoinRight>(&store), vec![(OperatorId(1), 1, 2)]);
}

#[test]
fn a_group_id_binds_as_twenty_four_bytes_so_its_order_is_its_unsigned_order() {
	let store = open();
	let low = left(0, 0);
	let high = left(u128::MAX, 0);
	set_one::<JoinLeft>(&store, OperatorId(1), &low, b"low");
	set_one::<JoinLeft>(&store, OperatorId(1), &high, b"high");
	let payloads: Vec<Vec<u8>> = scan::<JoinLeft>(&store, OperatorId(1)).into_iter().map(|(_, v)| v).collect();
	assert_eq!(payloads, vec![b"high".to_vec(), b"low".to_vec()], "Desc<GroupId> must serve the largest first");
	let width: i64 = with_conn(&store, |conn| {
		conn.query_row(r#"SELECT LENGTH("group") FROM "operator_join_left_1" LIMIT 1"#, [], |row| row.get(0))
			.unwrap()
	});
	assert_eq!(width, GroupId::WIDTH as i64);
}

#[test]
fn a_key_column_above_the_signed_range_still_sorts_after_every_smaller_one() {
	let store = open();
	let rows = [0u64, 1, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX];
	for row in rows {
		set_one::<JoinLeft>(&store, OperatorId(1), &left(1, row), &row.to_be_bytes());
	}
	let served: Vec<u64> =
		scan::<JoinLeft>(&store, OperatorId(1)).into_iter().map(|(key, _)| key.row.0.0).collect();
	assert_eq!(served, rows, "Asc<RowNumber> must serve the whole unsigned range in order");
}

#[test]
fn a_u64_key_column_is_eight_bytes_wide() {
	let store = open();
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 7), b"x");
	let width: i64 = with_conn(&store, |conn| {
		conn.query_row(r#"SELECT LENGTH("row") FROM "operator_join_left_1" LIMIT 1"#, [], |row| row.get(0))
			.unwrap()
	});
	assert_eq!(width, 8);
}

#[test]
fn a_keyspace_with_no_suffix_columns_still_addresses_one_row_per_group() {
	let ddl = create_table(KEYSPACES.iter().find(|spec| spec.name == TimerWheel::NAME).unwrap(), OperatorId(1));
	let conn = Connection::open_in_memory().unwrap();
	conn.execute_batch(&ddl).unwrap();
	assert!(ddl.contains("PRIMARY KEY"), "{ddl}");
	assert!(conn.prepare(&format!(r#"SELECT * FROM "{}""#, <TimerWheel as SqlKey>::table(OperatorId(1)))).is_ok());
}

#[test]
fn a_keyspace_with_no_key_columns_holds_one_row_per_operator() {
	let store = open();
	let key = RingbufferNextRowKey {};
	set_one::<RingbufferNextRow>(&store, OperatorId(1), &key, b"first");
	set_one::<RingbufferNextRow>(&store, OperatorId(1), &key, b"second");
	set_one::<RingbufferNextRow>(&store, OperatorId(2), &key, b"other");
	assert_eq!(scan::<RingbufferNextRow>(&store, OperatorId(1)), vec![(key, b"second".to_vec())]);
	assert_eq!(
		store.get(OperatorId(1), &[&encode::<RingbufferNextRow>(&key).into_encoded()]).unwrap(),
		vec![Some(EncodedPodRow::new(b"second"))]
	);
	remove_one::<RingbufferNextRow>(&store, OperatorId(1), &key);
	assert!(scan::<RingbufferNextRow>(&store, OperatorId(1)).is_empty());
	assert_eq!(get::<RingbufferNextRow>(&store, OperatorId(2), &key).as_deref(), Some(b"other".as_slice()));
}

fn reprepares(conn: &Connection) -> i32 {
	let mut total = 0;
	// SAFETY: conn is borrowed for the whole walk, so its handle and every statement it owns stay alive
	unsafe {
		let db = conn.handle();
		let mut stmt = sqlite3_next_stmt(db, null_mut());
		while !stmt.is_null() {
			total += sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_REPREPARE, 0);
			stmt = sqlite3_next_stmt(db, stmt);
		}
	}
	total
}

#[test]
fn a_range_read_runs_its_cached_statement_without_preparing_it_again() {
	let store = seeded();
	with_conn(&store, |conn| {
		for row in 0u64..3 {
			let bounds = KeyRange::new(Bound::Included(left(2, row)), Bound::Excluded(left(1, row)));
			assert!(!conn_range::<JoinLeft>(conn, OperatorId(1), &bounds, 2).is_empty());
			assert!(!conn_last::<JoinLeft>(conn, OperatorId(1), &bounds, 2).is_empty());
			let suffix = KeyRange::new(Bound::Included(left(1, row)), Bound::Included(left(1, 3)));
			assert!(!range_in::<JoinLeft>(conn, OperatorId(1), &[group(1), group(2)], &suffix, 2, "ASC")
				.is_empty());
			assert!(!conn_keys_after::<JoinLeft>(conn, OperatorId(1), Some(&left(2, row)), 2).is_empty());
		}
		assert_eq!(reprepares(conn), 0, "every range shape must reuse its prepared statement on the next call");
	});
}

#[test]
fn a_flush_into_existing_tables_leaves_every_cached_read_prepared() {
	let store = open();
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 1), b"first");
	let reads = |store: &SqlitePersistent| {
		assert!(get::<JoinLeft>(store, OperatorId(1), &left(1, 1)).is_some());
		assert!(!scan::<JoinLeft>(store, OperatorId(1)).is_empty());
		assert!(!keys_after::<JoinLeft>(store, OperatorId(1), None, 2).is_empty());
	};
	reads(&store);
	set_one::<JoinLeft>(&store, OperatorId(1), &left(1, 2), b"second");
	reads(&store);
	assert_eq!(with_conn(&store, reprepares), 0);
}
