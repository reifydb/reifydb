// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::common::CommitVersion;
use reifydb_value::value::duration::Duration;

use crate::{WithSubsystem, testing::db::TestDb};

const WAIT: Duration = Duration::from_seconds_const(1);
const NOTHING: Duration = Duration::from_milliseconds_const(0);
const UNREACHABLE: u64 = 1000;

fn flow_db() -> TestDb {
	// A deferred view only fills when actors run, so a wait that does not run them never sees it caught up.
	let db = TestDb::builder().memory(|builder| builder.with_flow(|flow| flow));
	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE TABLE test::src { id: int32 }");
	db.admin("CREATE DEFERRED VIEW test::v { id: int32 } AS { FROM test::src }");
	db
}

fn current(db: &TestDb) -> CommitVersion {
	db.progress().tx().current().expect("the current commit version")
}

#[test]
fn a_reader_behind_its_target_reaches_it_through_the_wait() {
	// Under dst nothing else runs the reader, so a wait that only sleeps leaves it behind forever.
	let db = flow_db();
	db.command("INSERT test::src [{ id: 1 }, { id: 2 }]");
	let target = current(&db);
	let reader = db.progress().reader();
	assert!(reader.ephemeral_subscription() < target, "the reader must start behind, or the wait proves nothing");

	assert!(reader.wait_for_ephemeral_subscription(target, WAIT), "the wait must drive the reader to {target:?}");
	assert!(reader.ephemeral_subscription() >= target);
}

#[test]
fn a_target_that_never_comes_ends_the_wait_with_false_instead_of_a_hang() {
	// A budget derived from the timeout must run out, or a missing commit hangs the whole suite.
	let db = flow_db();
	let target = CommitVersion(current(&db).0 + UNREACHABLE);

	assert!(!db.progress().reader().wait_for_ephemeral_subscription(target, WAIT));
	assert!(!db.progress().reader().wait_for_flow_caught_up(target, WAIT).expect("no flow is poisoned"));
}

#[test]
fn a_zero_timeout_only_checks_and_drives_nothing() {
	// A zero timeout is a plain check: it must neither run actors nor report a position it never reached.
	let db = flow_db();
	db.command("INSERT test::src [{ id: 1 }]");
	let target = current(&db);
	let reader = db.progress().reader();
	let before = reader.ephemeral_subscription();
	assert!(before < target, "the reader must start behind, or the check proves nothing");

	assert!(!reader.wait_for_ephemeral_subscription(target, NOTHING));
	assert_eq!(reader.ephemeral_subscription(), before, "a zero timeout must not have stepped the reader");
}

#[test]
fn a_flow_wait_reaches_the_view_commit_and_the_view_holds_the_rows() {
	// await_all_flows reads this position, so a wait that never drives the flow fails every view test.
	let db = flow_db();
	db.command("INSERT test::src [{ id: 1 }, { id: 2 }, { id: 3 }]");
	let target = current(&db);
	let reader = db.progress().reader();
	assert!(reader.flow_caught_up() < target, "the flow must start behind, or the wait proves nothing");

	assert!(reader.wait_for_flow_caught_up(target, WAIT).expect("no flow is poisoned"));
	assert_eq!(db.query("FROM test::v")[0].row_count(), 3, "the view must hold every source row once caught up");
}
