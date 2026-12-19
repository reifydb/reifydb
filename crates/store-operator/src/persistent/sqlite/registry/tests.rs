// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::forget;

use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				due::{CustomManagedLatest, CustomManagedLatestKey},
				join::{JoinLeft, JoinLeftKey},
				operator_queue::OPERATOR_QUEUES,
			},
			state::{group::GroupId, mask::KeyspaceMask},
			traits::Keyspace,
		},
		typed::direction::{Asc, Desc},
	},
};
use reifydb_runtime::shutdown::Shutdown;
use reifydb_sqlite::SqliteConfig;
use reifydb_value::{util::hash::Hash128, value::row_number::RowNumber};
use rusqlite::params;

use crate::persistent::sqlite::{
	SqlitePersistent,
	operator_queue::table,
	registry::TableRegistry,
	tests::{encode, get, keys_after, open, remove_one, scan, set_one, with_conn},
};

const OWNER: OperatorId = OperatorId(1);
const STRANGER: OperatorId = OperatorId(2);

fn key() -> JoinLeftKey {
	JoinLeftKey {
		group: Desc(GroupId::hashed(Hash128(1))),
		row: Asc(RowNumber(1)),
	}
}

#[test]
fn a_read_for_an_operator_without_a_table_answers_empty() {
	let store = open();
	set_one::<JoinLeft>(&store, OWNER, &key(), b"mine");
	assert_eq!(get::<JoinLeft>(&store, STRANGER, &key()), None);
	assert!(scan::<JoinLeft>(&store, STRANGER).is_empty());
	assert!(keys_after::<JoinLeft>(&store, STRANGER, None, 10).is_empty());
	assert_eq!(store.get(STRANGER, &[&encode::<JoinLeft>(&key()).into_encoded()]).unwrap(), vec![None]);
	assert!(store
		.group_page_after(STRANGER, &[key().group.0], None, 10, KeyspaceMask::all())
		.unwrap()
		.items
		.is_empty());
	assert!(store.range_batch(STRANGER, EncodedKeyRange::all(), 10).unwrap().items.is_empty());
}

#[test]
fn every_keyspace_holding_rows_is_reported_occupied() {
	let store = open();
	set_one::<JoinLeft>(&store, OWNER, &key(), b"left");
	set_one::<CustomManagedLatest>(
		&store,
		OWNER,
		&CustomManagedLatestKey {
			group: Desc(GroupId::hashed(Hash128(9))),
		},
		b"latest",
	);
	let occupied = store.occupied_keyspaces(OWNER).unwrap();
	assert!(occupied.contains(&JoinLeft::ID) && occupied.contains(&CustomManagedLatest::ID), "{occupied:?}");
}

#[test]
fn an_operator_whose_rows_were_all_removed_is_not_reported_occupied() {
	let store = open();
	set_one::<JoinLeft>(&store, OWNER, &key(), b"left");
	remove_one::<JoinLeft>(&store, OWNER, &key());
	assert!(store.occupied_keyspaces(OWNER).unwrap().is_empty());
}

#[test]
fn only_operators_still_holding_rows_are_listed() {
	let store = open();
	set_one::<JoinLeft>(&store, STRANGER, &key(), b"left");
	set_one::<JoinLeft>(&store, OWNER, &key(), b"left");
	let mut listed = store.occupied_operators().unwrap();
	listed.sort_unstable();
	assert_eq!(listed, vec![OWNER, STRANGER]);
	remove_one::<JoinLeft>(&store, OWNER, &key());
	assert_eq!(store.occupied_operators().unwrap(), vec![STRANGER]);
}

#[test]
fn a_remove_only_flush_creates_no_table() {
	let store = open();
	remove_one::<JoinLeft>(&store, OWNER, &key());
	assert!(store.occupied_keyspaces(OWNER).unwrap().is_empty());
	let tables: i64 = with_conn(&store, |conn| {
		conn.query_row(
			r#"SELECT COUNT(*) FROM "sqlite_master" WHERE "name" = 'operator_join_left_1'"#,
			[],
			|row| row.get(0),
		)
		.unwrap()
	});
	assert_eq!(tables, 0);
}

#[test]
fn a_reopened_store_finds_the_tables_created_before_the_restart() {
	let (config, _guard) = SqliteConfig::in_memory();
	let first = SqlitePersistent::new(config.clone());
	set_one::<JoinLeft>(&first, OWNER, &key(), b"kept");
	first.shutdown().unwrap();
	let second = SqlitePersistent::new(config);
	assert_eq!(second.occupied_keyspaces(OWNER).unwrap(), vec![JoinLeft::ID]);
}

#[test]
fn a_reopened_store_with_tables_reads_as_written() {
	let (config, _guard) = SqliteConfig::in_memory();
	let first = SqlitePersistent::new(config.clone());
	set_one::<JoinLeft>(&first, OWNER, &key(), b"kept");
	first.shutdown().unwrap();
	let second = SqlitePersistent::new(config);
	assert_eq!(get::<JoinLeft>(&second, OWNER, &key()).as_deref(), Some(b"kept".as_slice()));
}

#[test]
#[should_panic(expected = "does not name a keyspace and an operator")]
fn a_stray_operator_table_stops_the_open() {
	let (config, _guard) = SqliteConfig::in_memory();
	let first = SqlitePersistent::new(config.clone());
	with_conn(&first, |conn| conn.execute_batch(r#"CREATE TABLE "operator_join_left" ("x" INTEGER)"#).unwrap());
	first.shutdown().unwrap();
	SqlitePersistent::new(config);
}

#[test]
fn a_failed_sqlite_close_fails_the_operator_store_shutdown() {
	let store = open();
	with_conn(&store, |conn| forget(conn.prepare("SELECT 1").unwrap()));
	assert!(store.shutdown().is_err(), "a busy connection must fail the shutdown");
}

#[test]
fn a_fresh_store_opens_and_its_registry_lists_only_state_tables() {
	// The schema creates the operator queue tables before the registry loads, so reading one as a state table
	// panics every open.
	let store = open();
	set_one::<JoinLeft>(&store, OWNER, &key(), b"left");
	with_conn(&store, |conn| {
		let registry = TableRegistry::load(conn);
		assert_eq!(registry.snapshot().keys().copied().collect::<Vec<_>>(), vec![OWNER]);
		assert_eq!(registry.mask(OWNER).held(), vec![JoinLeft::ID]);
	});
}

#[test]
fn operator_queue_tables_holding_rows_never_register_a_state_table() {
	// A queue row under an operator id must not make that operator look like it holds state tables.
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
		assert!(TableRegistry::load(conn).is_empty(), "queue rows must not register a state table");
	});
}
