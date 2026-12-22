// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_dst)]
use reifydb::Migration;
use reifydb_testing::engine::TestEngine;
#[cfg(reifydb_dst)]
use reifydb_testing::{db::TestDb, prelude::*};
#[cfg(reifydb_dst)]
use reifydb_value::value::duration::Duration;

use super::Bootloader;

const REQUIRED: &str = "FLOW_105";

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::t { id: int32 } WITH { time: processing }");
	t
}

fn require_flow(t: &TestEngine) -> Result<(), (String, String)> {
	Bootloader::new(t.inner().clone()).require_flow().map_err(|err| {
		let diagnostic = err.diagnostic();
		(diagnostic.code.clone(), diagnostic.message.clone())
	})
}

#[test]
fn a_stored_deferred_view_fails_the_boot_when_flow_is_not_running() {
	// A view created while flow ran and reopened without it would start fine and stay frozen with no error.
	let t = engine();
	t.admin("CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t }");

	let (code, message) = require_flow(&t).expect_err("one deferred view needs the flow subsystem");

	assert_eq!(code, REQUIRED, "{message}");
	assert!(message.contains("1 deferred view"), "the error must say how many views are stuck: {message}");
}

#[test]
fn a_stored_durable_subscription_fails_the_boot_when_flow_is_not_running() {
	// A subscription is not a view, so a check that only counts views lets its consumers wait for ever.
	let t = engine();
	t.admin(
		"CREATE DURABLE SUBSCRIPTION app::feed { id: int32 } WITH { queue: { retry: { attempts: 3, backoff: 100ms } \
		 } } AS { FROM app::t MAP { id } }",
	);

	let (code, message) = require_flow(&t).expect_err("one durable subscription needs the flow subsystem");

	assert_eq!(code, REQUIRED, "{message}");
	assert!(
		message.contains("1 durable subscription"),
		"the error must say how many subscriptions are stuck: {message}"
	);
}

#[test]
fn a_database_that_holds_nothing_for_flow_boots_without_it() {
	// A database that never used flow, or dropped what did, must keep starting on a build without flow.
	let t = engine();
	assert_eq!(require_flow(&t), Ok(()), "tables alone need no flow subsystem");

	t.admin("CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t }");
	t.admin("DROP VIEW app::v");
	assert_eq!(require_flow(&t), Ok(()), "a dropped view must not keep the boot failing");
}

#[test]
fn a_database_that_holds_only_transactional_views_boots_without_flow() {
	// A transactional view stores a flow too but runs inside the write, so counting stored flows refuses it
	// wrongly.
	let t = engine();
	t.admin("CREATE TRANSACTIONAL VIEW app::tv { id: int32 } AS { FROM app::t }");

	assert_eq!(require_flow(&t), Ok(()), "a transactional view needs no flow subsystem");
}

#[cfg(reifydb_dst)]
#[test]
fn a_view_created_by_a_migration_fills_when_actors_are_stepped() {
	// Under dst nothing runs the flow actors between their creation and the migration, so a missed step leaves the
	// view empty.
	let db = TestDb::builder()
		.with_flow(|flow| flow)
		.with_migrations(vec![
			Migration::new("001_schema", vec!["CREATE NAMESPACE app", "CREATE TABLE app::t { id: int32 }"]),
			Migration::new(
				"002_view",
				vec![
					"CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t }",
					"INSERT app::t [{ id: 1 }, { id: 2 }]",
				],
			),
		])
		.memory();

	assert_eq!(
		db.await_exact_row_count("FROM app::v", 2, Duration::from_seconds_const(10)),
		2,
		"the view must hold both rows its own migration inserted"
	);
}
