// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicBool, Ordering},
};

use reifydb::{
	Database, DatabaseOptions, EmbeddedRuntimeConfig, Params, Sqlite, SqliteConfig, WithSubsystem,
	database_builder, embedded, server,
};
use reifydb_testing::tempdir::temp_dir;

const NOT_RUNNING: &str = "FLOW_104";
const REQUIRED: &str = "FLOW_105";
const DEFERRED_VIEW: &str = "CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t }";

fn source(db: &Database) {
	db.admin_as_root("CREATE NAMESPACE app", Params::None).expect("create namespace");
	db.admin_as_root("CREATE TABLE app::t { id: int32 }", Params::None).expect("create table");
}

fn view_rows_after_one_write(db: &Database) -> usize {
	// caught_up is the public wait, so a database with no flow returns at once and reads an empty view.
	db.admin_as_root(DEFERRED_VIEW, Params::None).expect("create deferred view");
	db.command_as_root("INSERT app::t [{ id: 1 }]", Params::None).expect("insert");
	db.caught_up().expect("caught up after the insert");
	db.query_as_root("FROM app::v", Params::None)
		.expect("read the view")
		.iter()
		.map(|result_set| result_set.row_count())
		.sum()
}

#[test]
fn an_embedded_database_built_with_no_flow_call_fills_a_deferred_view() {
	// Flow must be on unless it is turned off; a builder that needs the call stores views that never fill.
	let db = embedded::memory().build().expect("memory database builds");
	source(&db);

	assert_eq!(view_rows_after_one_write(&db), 1, "the view must follow its source with no with_flow call");
}

#[test]
fn a_server_database_built_with_no_flow_call_fills_a_deferred_view() {
	// The server builder keeps its own flow setting, so the default has to hold there as well.
	let db = server::memory().build().expect("server database builds");
	source(&db);

	assert_eq!(view_rows_after_one_write(&db), 1, "the view must follow its source with no with_flow call");
}

#[test]
fn the_last_of_with_flow_and_without_flow_decides() {
	// Two calls that each keep their own state would leave the outcome to the order the builder reads them in.
	let off = embedded::memory().with_flow(|flow| flow).without_flow().build().expect("memory database builds");
	source(&off);
	let refused =
		off.admin_as_root(DEFERRED_VIEW, Params::None).expect_err("flow was turned off last").diagnostic();
	assert_eq!(refused.code, NOT_RUNNING, "{refused:?}");

	let on = embedded::memory().without_flow().with_flow(|flow| flow).build().expect("memory database builds");
	source(&on);
	assert_eq!(view_rows_after_one_write(&on), 1, "flow was turned on last, so the view must fill");
}

#[test]
fn a_configurator_passed_to_with_flow_is_the_one_that_runs() {
	// The default must only stand in for a missing configurator, or custom operators silently stop registering.
	let ran = Arc::new(AtomicBool::new(false));
	let seen = ran.clone();

	let db = embedded::memory()
		.with_flow(move |flow| {
			seen.store(true, Ordering::SeqCst);
			flow
		})
		.build()
		.expect("memory database builds");
	source(&db);

	assert!(ran.load(Ordering::SeqCst), "the configurator given to with_flow must be called during the build");
	assert_eq!(view_rows_after_one_write(&db), 1, "flow must run with the given configurator");
}

#[test]
fn a_database_with_a_stored_deferred_view_refuses_to_build_without_flow() {
	// A restart that lost flow must stop at boot; otherwise the view stays frozen with no error.
	temp_dir(|dir| {
		let path = dir.join("flow_lost_on_restart.reifydb");
		{
			let db = embedded::sqlite(SqliteConfig::new(&path)).build().expect("first life builds");
			source(&db);
			db.admin_as_root(DEFERRED_VIEW, Params::None).expect("create deferred view");
		}
		let mut options = DatabaseOptions::default();
		let builder = database_builder(
			Sqlite::new(SqliteConfig::new(&path)),
			None::<EmbeddedRuntimeConfig>,
			&mut options,
		)
		.expect("stores open");
		let err = builder.build().err().expect("a build with no flow must be refused");
		assert_eq!(err.diagnostic().code, REQUIRED);
		Ok(())
	})
	.expect("temp dir");
}
