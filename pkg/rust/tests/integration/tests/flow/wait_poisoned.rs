// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{runtime::context::clock::Clock, value::value::duration::Duration as ValueDuration};
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn waiting_on_a_poisoned_flow_fails_fast_naming_the_cause() {
	// A poisoned flow never moves the flow watermark, so the wait must stop with its cause instead of burning the
	// timeout.
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	db.admin("create namespace test");
	db.admin("create table test::src { id: int32, s: utf8 }");
	db.admin("create deferred view test::broken { v: int32 } as { from test::src map { v: cast(s, int32) } }");
	db.command("insert test::src [{ id: 1, s: 'abc' }]");
	let target = db.progress().tx().current().unwrap();
	let started = Clock::Real.instant();
	let err = db
		.poll_until_advancing(
			|| {
				db.progress()
					.reader()
					.wait_for_flow_caught_up(target, ValueDuration::from_seconds(30).unwrap())
					.err()
			},
			ValueDuration::from_seconds(30).unwrap(),
		)
		.expect("a poisoned flow must make the wait an error, never a plain timeout");
	let elapsed = started.elapsed();
	assert!(
		elapsed < ValueDuration::from_seconds(10).unwrap().to_std(),
		"the wait must fail soon after the poison, took {elapsed:?}"
	);
	let message = format!("{err}");
	assert!(message.contains("CAST_002"), "the error must carry the flow failure cause, got: {message}");
}
