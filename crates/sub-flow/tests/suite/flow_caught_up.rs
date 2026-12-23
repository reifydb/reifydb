// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// `await_all_flows` blocks on `flow_consumer()`, so a position pinned at 0 hangs every test that
// uses it, and one that advances on discovery rather than on commit races the following query
// against an unmaterialized view. The wall-clock deadline turns the first into a timeout.

use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::duration::Duration;

fn setup() -> TestDb {
	// `.with_flow(...)` installs the subsystem that registers the caught-up position.
	TestDb::builder().running_clock().with_flow(|f| f).memory()
}

#[test]
fn flow_consumer_position_advances_to_committed_version() {
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32 }");
	db.admin("CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t MAP { id } }");

	db.command("INSERT app::t [{ id: 1 }, { id: 2 }, { id: 3 }]");

	// The highest committed version right after the insert, which the pipeline must catch up to.
	let target = db.progress().tx().current().expect("current version");

	// Without a limit on this wait a position that never advances would hang the test instead of failing it.
	let caught_up = || db.progress().reader().flow_caught_up();
	db.poll_until(|| (caught_up() >= target).then_some(()), Duration::from_seconds_const(10)).unwrap_or_else(
		|| {
			panic!(
				"flow consumer position did not reach the committed version within 10s: \
			 flow_consumer={} target={} (the flow subsystem is not advancing \
			 FlowCaughtUpPosition - every await-based flow test will hang)",
				caught_up().0,
				target.0
			)
		},
	);

	// Queried with no seal poll, so `flow_consumer() >= target` has to be a true materialization
	// barrier: a position that advanced on discovery reads an empty view here.
	let rows: usize = db.row_count("FROM app::v");
	assert_eq!(
		rows, 3,
		"the deferred view must be fully materialized the instant flow_consumer reaches the committed \
		 version (caught-up must imply materialized); got {rows}"
	);
}
