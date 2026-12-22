// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::SqliteConfig;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(10);
const NOT_RUNNING: &str = "FLOW_104";

const DEFERRED_VIEW: &str = "CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t }";
const QUEUE_VIEW: &str = "CREATE DEFERRED QUEUE VIEW app::q { id: int32, kind: utf8 } WITH { partition: { by: { kind } }, \
                          fifo: { ordered_by: id }, retention: { done: 7d }, retry: { attempts: 9, backoff: 30s } } AS { \
                          FROM app::src }";
const DURABLE_SUBSCRIPTION: &str = "CREATE DURABLE SUBSCRIPTION app::feed { id: int32 } WITH { queue: { retry: { \
                                    attempts: 3, backoff: 100ms } } } AS { FROM app::t MAP { id } }";
const GROUP: &str = "CREATE DEFERRED WINDOWED VIEW GROUP app::grp { g: int32, total: int64 } WITH { members: [ { view: \
                     app::grp_1s, duration: 1s } ] } AS { FROM app::events WINDOW TUMBLING { total: math::sum(v) } BY { \
                     g } }";

fn sources(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32 } WITH { time: processing }");
	db.admin("CREATE TABLE app::src { id: int32, kind: utf8 } WITH { time: processing }");
	db.admin("CREATE TABLE app::events { id: int32, g: int32, v: int32, ts: datetime } WITH { time: event(ts) }");
}

fn offline_memory() -> TestDb {
	let db = TestDb::builder().running_clock().without_flow().memory();
	sources(&db);
	db
}

fn online(config: &SqliteConfig) -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f).sqlite(config.clone())
}

fn offline(config: &SqliteConfig) -> TestDb {
	TestDb::builder().running_clock().without_flow().sqlite(config.clone())
}

fn stop_offline(db: &mut TestDb) {
	// A stop right after a write must not race that write's own release into the commit queue.
	let head = db.engine().current_version().expect("the current version after the last write");
	db.poll_until(|| (db.engine().commit_released() >= head).then_some(()), TIMEOUT)
		.expect("the last write was never released before the stop");
	db.stop();
}

#[derive(Debug, PartialEq)]
struct Stored {
	views: usize,
	flows: usize,
	queues: usize,
	namespaces: usize,
	groups: usize,
}

fn stored(db: &TestDb) -> Stored {
	Stored {
		views: db.row_count("FROM system::views"),
		flows: db.row_count("FROM system::flows"),
		queues: db.row_count("FROM system::queues"),
		namespaces: db.row_count("FROM system::namespaces"),
		groups: db.row_count("FROM system::windowed_view_groups"),
	}
}

fn refusal_code(db: &TestDb, rql: &str) -> String {
	match db.try_admin(rql) {
		Ok(_) => panic!("nothing can run this flow, so the create must be refused: {rql}"),
		Err(err) => err.diagnostic().code.clone(),
	}
}

#[test]
fn a_deferred_view_is_refused_while_flow_is_offline_and_leaves_nothing_behind() {
	// A view stored with nothing to run it never fills and never errors, which is the silent state to remove.
	let db = offline_memory();
	let before = stored(&db);

	assert_eq!(refusal_code(&db, DEFERRED_VIEW), NOT_RUNNING);

	assert_eq!(stored(&db), before, "a refused create must not leave a view or a flow");
	assert!(db.try_query("FROM app::v").is_err(), "a refused create must not leave a readable view");
}

#[test]
fn a_durable_subscription_is_refused_while_flow_is_offline_and_leaves_no_queue() {
	// The queue is created before the flow, so a refusal that does not roll back leaks a queue nobody drains.
	let db = offline_memory();
	let before = stored(&db);

	assert_eq!(refusal_code(&db, DURABLE_SUBSCRIPTION), NOT_RUNNING);

	assert_eq!(stored(&db), before, "a refused create must not leave a queue, a view or a flow");
}

#[test]
fn every_create_that_stores_a_flow_for_the_subsystem_is_refused_while_flow_is_offline() {
	// One create path that skips the check is one way back to a flow that never runs.
	let db = offline_memory();
	let before = stored(&db);

	for (kind, rql) in [
		("deferred view", DEFERRED_VIEW),
		("queue view", QUEUE_VIEW),
		("durable subscription", DURABLE_SUBSCRIPTION),
		("windowed view group", GROUP),
	] {
		assert_eq!(refusal_code(&db, rql), NOT_RUNNING, "{kind}");
		assert_eq!(stored(&db), before, "a refused {kind} must leave the catalog as it was");
	}
}

#[test]
fn tables_writes_and_queries_work_while_flow_is_offline() {
	// The refusal must stop flows only; a database opened to repair data has to stay usable.
	let db = offline_memory();

	db.command("INSERT app::t [{ id: 1 }, { id: 2 }]");

	assert_eq!(db.row_count("FROM app::t"), 2);
	assert_eq!(db.row_count("FROM app::t FILTER { id == 2 }"), 1);
}

#[test]
fn a_database_holding_a_view_opens_offline_with_the_view_frozen_and_the_source_writable() {
	// The escape hatch is the one allowed way to open stored flows with nothing to run them.
	let (config, _guard) = SqliteConfig::test();
	{
		let mut db = online(&config);
		sources(&db);
		db.admin(DEFERRED_VIEW);
		db.command("INSERT app::t [{ id: 1 }, { id: 2 }]");
		assert_eq!(db.await_exact_row_count("FROM app::v", 2, TIMEOUT), 2, "the first life must fill the view");
		db.stop();
	}

	let mut db = TestDb::builder()
		.running_clock()
		.without_flow()
		.try_sqlite(config.clone())
		.unwrap_or_else(|err| panic!("a database opened without flow on purpose must boot: {err}"));
	db.command("INSERT app::t [{ id: 3 }]");

	assert_eq!(db.row_count("FROM app::t"), 3, "the source must take writes while flow is offline");
	assert_eq!(db.row_count("FROM app::v"), 2, "the view must stay as the first life left it");
	stop_offline(&mut db);
}

#[test]
fn rows_written_while_flow_was_offline_reach_the_view_once_flow_is_back() {
	// An offline life that loses its writes for the view would make the hatch a data loss switch.
	let (config, _guard) = SqliteConfig::test();
	{
		let mut db = online(&config);
		sources(&db);
		db.admin(DEFERRED_VIEW);
		db.command("INSERT app::t [{ id: 1 }, { id: 2 }]");
		assert_eq!(db.await_exact_row_count("FROM app::v", 2, TIMEOUT), 2, "the first life must fill the view");
		db.stop();
	}
	{
		let mut db = offline(&config);
		db.command("INSERT app::t [{ id: 3 }, { id: 4 }]");
		stop_offline(&mut db);
	}

	let db = online(&config);

	assert_eq!(
		db.await_exact_row_count("FROM app::v", 4, TIMEOUT),
		4,
		"the view must hold the two rows of the first life and the two written while flow was offline"
	);
	assert_eq!(db.row_count("FROM app::v FILTER { id == 4 }"), 1, "the last offline row must be in the view");
}

#[test]
fn a_windowed_view_group_is_refused_while_flow_is_offline_and_leaves_no_member() {
	// A group creates a namespace entry, member views and one flow; a half create strands all of them.
	let db = offline_memory();
	let before = stored(&db);

	assert_eq!(refusal_code(&db, GROUP), NOT_RUNNING);

	assert_eq!(stored(&db), before, "a refused group must leave no group, member, namespace or flow");
	assert!(db.try_query("FROM app::grp_1s").is_err(), "a refused group must not leave a readable member");
}

#[test]
fn events_written_while_flow_was_offline_are_folded_into_the_windows_once_flow_is_back() {
	// Window state is built from the backlog; a group that skips it reports windows that never saw their events.
	let (config, _guard) = SqliteConfig::test();
	{
		let mut db = online(&config);
		sources(&db);
		db.admin(GROUP);
		db.await_all_flows_advancing(TIMEOUT);
		db.stop();
	}
	{
		let mut db = offline(&config);
		db.command("INSERT app::events [{ id: 1, g: 1, v: 10, ts: datetime::from_epoch_millis(1000) }]");
		db.command("INSERT app::events [{ id: 2, g: 1, v: 1, ts: datetime::from_epoch_millis(7000) }]");
		stop_offline(&mut db);
	}

	let db = online(&config);

	let closed = db.await_exact_row_count("FROM app::grp_1s FILTER { total == 10 }", 1, TIMEOUT);
	assert_eq!(closed, 1, "the member must hold the window whose only event was written offline");
}

#[test]
fn a_transactional_view_is_created_and_maintained_while_flow_is_offline() {
	// A transactional view runs inside the write and never needed the flow subsystem, so it must not be refused.
	let db = offline_memory();

	db.try_admin("CREATE TRANSACTIONAL VIEW app::tv { id: int32 } AS { FROM app::t }")
		.unwrap_or_else(|err| panic!("a transactional view needs no flow subsystem: {err}"));
	db.command("INSERT app::t [{ id: 1 }, { id: 2 }]");

	assert_eq!(db.row_count("FROM app::tv"), 2, "the view must hold both rows right after the write");
}
