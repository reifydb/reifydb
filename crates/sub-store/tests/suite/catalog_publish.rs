// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, sync::Arc};

use reifydb::WithInterceptorBuilder;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{common::CommitVersion, interface::catalog::policy::PolicyId};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sub_store::subsystem::StorageConfig;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_transaction_api::{
	interceptor::{
		interceptors::Interceptors,
		transaction::{PrePublishContext, PrePublishInterceptor},
	},
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{duration::Duration, identity::IdentityId},
};

const POLICY: &str = "CREATE TABLE POLICY p ON test::t { from: { filter { true } } }";

struct Snapshot {
	query: QueryTransaction,
	first: String,
}

#[derive(Default)]
struct Reader {
	armed: Mutex<Option<(StandardEngine, &'static str)>>,
	snapshots: Mutex<Vec<Snapshot>>,
}

struct ReadBeforeFill(Arc<Reader>);

impl PrePublishInterceptor for ReadBeforeFill {
	fn intercept(&self, _ctx: &mut PrePublishContext<'_>) -> Result<(), ValueError> {
		// The snapshot must open before the catalog cache is filled, otherwise the gap is never entered.
		let armed = self.0.armed.lock().clone();
		if let Some((engine, rql)) = armed {
			let mut query = engine.begin_query(IdentityId::system())?;
			let first = answer(&mut query, rql);
			self.0.snapshots.lock().push(Snapshot {
				query,
				first,
			});
		}
		Ok(())
	}
}

fn answer(query: &mut QueryTransaction, rql: &str) -> String {
	let result = query.rql(rql, Params::None);
	match result.error {
		Some(error) => format!("error {}", error.code),
		None => result.result_sets.iter().map(|result_set| result_set.to_string()).collect(),
	}
}

fn sealed_blocks(db: &TestDb) -> usize {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut query = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut query);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let series = catalog.find_series_by_name(&mut tx, namespace.id(), "s").expect("find series").expect("series");
	catalog.list_column_blocks_for_series(&mut tx, series.id).expect("list series blocks").len()
}

fn seal_until(db: &TestDb, blocks: usize) {
	db.poll_until(
		|| {
			db.progress().store().expect("materialization registers a store trigger").run();
			(sealed_blocks(db) == blocks).then_some(())
		},
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.unwrap_or_else(|| panic!("want {blocks} sealed blocks, have {}", sealed_blocks(db)));
}

fn assert_one_answer_per_snapshot(setup: impl FnOnce(&TestDb), rql: &'static str, change: impl FnOnce(&TestDb)) {
	let reader = Arc::new(Reader::default());
	let hook = reader.clone();
	let mut builder = TestDb::builder().with_storage_config(StorageConfig {
		series_bucket_width: 10,
		materialize: true,
		..StorageConfig::default()
	});
	let interceptors = builder.interceptor_builder_mut();
	*interceptors = take(interceptors).add_factory(move |interceptors: &mut Interceptors| {
		interceptors.pre_publish.add(Arc::new(ReadBeforeFill(hook.clone())));
	});
	let db = builder.memory();
	db.admin("CREATE NAMESPACE test");
	setup(&db);
	let mut before = db.engine().begin_query(IdentityId::system()).expect("begin query");
	let before = answer(&mut before, rql);
	assert!(!before.starts_with("error"), "{rql} must work before the change, or two equal errors pass: {before}");

	*reader.armed.lock() = Some((db.engine().clone(), rql));
	change(&db);
	*reader.armed.lock() = None;

	let snapshots = take(&mut *reader.snapshots.lock());
	assert!(!snapshots.is_empty(), "the change must commit while a reader opens, or nothing is tested");
	for mut snapshot in snapshots {
		assert_eq!(snapshot.first, answer(&mut snapshot.query, rql), "one snapshot of {rql} gave two answers");
	}
}

#[test]
fn a_snapshot_opened_while_a_series_seals_keeps_every_row() {
	// One block must be cached first, otherwise the empty list falls back to the store and hides the gap.
	assert_one_answer_per_snapshot(
		|db| {
			db.admin("CREATE SERIES test::s { k: uint64, value: float64 } WITH { key: k }");
			db.command(
				"INSERT test::s [{ k: 1, value: 1.0 }, { k: 2, value: 2.0 }, { k: 11, value: 3.0 }]",
			);
			seal_until(db, 1);
		},
		"FROM test::s MAP { k, value }",
		|db| {
			db.command("INSERT test::s [{ k: 21, value: 4.0 }]");
			seal_until(db, 2);
		},
	);
}

#[test]
fn a_snapshot_opened_while_a_column_is_added_keeps_its_columns() {
	// The cached table must not lag the version, otherwise one snapshot first misses the column and then has it.
	assert_one_answer_per_snapshot(
		|db| {
			db.admin("CREATE TABLE test::t { a: int32 }");
			db.command("INSERT test::t [{ a: 1 }]");
		},
		"FROM test::t",
		|db| {
			db.admin("ALTER TABLE test::t ADD COLUMN b: Option(int64)");
		},
	);
}

#[test]
fn a_snapshot_opened_while_a_table_drops_gives_one_answer() {
	// The cached table must not outlive its rows, otherwise one snapshot first reads the table and then errors.
	assert_one_answer_per_snapshot(
		|db| {
			db.admin("CREATE TABLE test::t { a: int32 }");
			db.command("INSERT test::t [{ a: 1 }]");
		},
		"FROM test::t",
		|db| {
			db.admin("DROP TABLE test::t");
		},
	);
}

fn cached_columns(db: &TestDb) -> Vec<String> {
	let catalog = db.engine().catalog();
	let mut query = db.engine().begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut query);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	// The newest entry must be read, otherwise one filled at a version no reader has reached yet stays unseen.
	let table = catalog
		.cache()
		.find_table_by_name_at(namespace.id(), "t", CommitVersion(u64::MAX))
		.expect("the table must stay cached");
	table.columns.iter().map(|column| column.name.clone()).collect()
}

fn alter_and_read(db: &TestDb, column: &str) -> AdminTransaction {
	let mut txn = db.engine().begin_admin(IdentityId::system()).expect("begin admin");
	let alter = format!("ALTER TABLE test::t ADD COLUMN {column}: Option(int64)");
	assert!(txn.rql(&alter, Params::None).error.is_none(), "{alter} must work");
	let read = txn.rql("FROM test::t", Params::None);
	assert!(
		read.error.is_none() && read.result_sets[0].to_string().contains(column),
		"its own change must be readable"
	);
	txn
}

fn table_with_a_row() -> TestDb {
	let db = TestDb::builder().memory();
	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE TABLE test::t { a: int32 }");
	db.command("INSERT test::t [{ a: 1 }]");
	db
}

fn read(db: &TestDb) -> String {
	answer(&mut db.engine().begin_query(IdentityId::system()).expect("begin query"), "FROM test::t")
}

#[test]
fn a_rolled_back_alter_never_reaches_the_catalog_cache() {
	// A rollback clears nothing, so the change must never be cached or every later reader sees a column that never
	// was.
	let db = table_with_a_row();
	let before = read(&db);

	alter_and_read(&db, "b").rollback().expect("rollback");
	assert_eq!(cached_columns(&db), ["a"], "the rolled back column is in the catalog cache");
	assert_eq!(read(&db), before, "a rolled back change altered what readers see");

	alter_and_read(&db, "b").commit().expect("the same change must still commit");
	assert_eq!(
		cached_columns(&db),
		["a", "b"],
		"a committed column must be cached, or the check above proves nothing"
	);
}

#[test]
fn an_alter_refused_by_a_conflict_never_reaches_the_catalog_cache() {
	// The refusal comes after the fill was handed over, so it must be dropped or the loser overwrites the winner.
	let db = table_with_a_row();
	let mut loser = alter_and_read(&db, "lost");
	alter_and_read(&db, "won").commit().expect("the first commit must win");
	let before = read(&db);

	let refused = loser.commit().expect_err("the second change of one table must conflict");
	assert_eq!(refused.code, "TXN_001", "the commit must fail on the conflict, not on something earlier");
	assert_eq!(cached_columns(&db), ["a", "won"], "the refused column is in the catalog cache");
	assert_eq!(read(&db), before, "a refused change altered what readers see");
}

fn fail_script(db: &TestDb, first: &str) {
	// The last statement must fail on what the one before it did, otherwise nothing proves the script got that far.
	let script =
		format!("{first}; CREATE TABLE test::twice {{ a: int32 }}; CREATE TABLE test::twice {{ a: int32 }}");
	let error = db.engine().admin_as(IdentityId::system(), &script, Params::None).error;
	assert_eq!(error.expect("the script must fail").code, "CA_003", "the script must fail on its last statement");
	assert_eq!(
		db.engine().query_as(IdentityId::system(), "FROM test::twice", Params::None).error.unwrap().code,
		"CA_004"
	);
}

#[test]
fn a_script_that_fails_on_a_later_statement_leaves_no_earlier_change_in_the_catalog_cache() {
	// Every statement shares one commit, so an earlier change must never be cached or it outlives the script.
	let db = table_with_a_row();
	let before = read(&db);

	fail_script(&db, "ALTER TABLE test::t ADD COLUMN b: Option(int64)");
	assert_eq!(cached_columns(&db), ["a"], "the column of the failed script is in the catalog cache");
	assert_eq!(read(&db), before, "a failed script altered what readers see");

	fail_script(&db, "DROP TABLE test::t");
	assert_eq!(cached_columns(&db), ["a"], "the drop of the failed script reached the catalog cache");
	assert_eq!(read(&db), before, "a failed script dropped a table for readers");
}

fn cached_policies(db: &TestDb) -> Vec<PolicyId> {
	let catalog = db.engine().catalog();
	(0..100_000).filter(|id| catalog.cache().list_policy_operations(*id).is_some()).collect()
}

#[test]
fn a_script_that_fails_after_creating_a_policy_leaves_no_policy_operations_in_the_catalog_cache() {
	// The operations are not versioned, so an entry of a failed script must never be cached or it stays forever.
	let db = table_with_a_row();
	let before = cached_policies(&db);
	fail_script(&db, POLICY);
	assert_eq!(cached_policies(&db), before, "the failed script left policy operations behind");
	db.admin(POLICY);
	assert_eq!(cached_policies(&db).len(), before.len() + 1, "a committed policy must be cached");
}

#[test]
fn a_script_that_fails_after_dropping_a_policy_keeps_its_operations_in_the_catalog_cache() {
	// Nothing refills the entry, so it must survive or every later check of this policy reads the store.
	let db = table_with_a_row();
	db.admin(POLICY);
	let before = cached_policies(&db);
	assert!(!before.is_empty(), "the policy must be cached before the script, or losing it goes unseen");
	fail_script(&db, "DROP TABLE POLICY p");
	assert_eq!(cached_policies(&db), before, "the failed script removed the operations of a live policy");
}

#[test]
fn a_policy_dropped_earlier_in_a_transaction_has_no_operations_for_its_later_statements() {
	// The policy is still listed until the commit, so its operations must be gone or a dropped policy stays
	// enforced.
	let db = table_with_a_row();
	let before = cached_policies(&db);
	db.admin(POLICY);
	let id = *cached_policies(&db).iter().find(|id| !before.contains(id)).expect("the new policy must be cached");
	let catalog = db.engine().catalog();

	let mut txn = db.engine().begin_admin(IdentityId::system()).expect("begin admin");
	assert!(!catalog.list_policy_operations(&mut Transaction::Admin(&mut txn), id).unwrap().is_empty());
	assert!(txn.rql("DROP TABLE POLICY p", Params::None).error.is_none(), "the drop must work");
	assert!(catalog.list_policy_operations(&mut Transaction::Admin(&mut txn), id).unwrap().is_empty());
}

#[test]
fn a_policy_created_and_dropped_in_one_script_leaves_no_operations_in_the_catalog_cache() {
	// The operations must be filled before the drop is applied, otherwise they come back after it and stay forever.
	let db = table_with_a_row();
	let before = cached_policies(&db);
	db.admin(&format!("{POLICY}; DROP TABLE POLICY p"));
	assert_eq!(cached_policies(&db), before, "a policy that never lived is in the catalog cache");
}
