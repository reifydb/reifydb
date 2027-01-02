// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use reifydb::{model::interface::catalog::ephemeral_subscription::EphemeralSubscriptionRows, value::params::Params};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::{duration::Duration, ephemeral_subscription::hydrate_rows::HydrateRows};

use crate::gate::{GatedPassThrough, gate, set_gate};

const SETTLE: Duration = Duration::from_seconds_const(10);
const HELD: Duration = Duration::from_milliseconds_const(100);
const GATE: &str = "stop_while_a_flow_works";

#[test]
fn a_stop_waits_for_a_flow_that_is_still_working_on_committed_writes() {
	// A stop that only compares commits with the reader loses the rows of an unfinished flow.
	set_gate(GATE, true);
	let mut db = TestDb::builder()
		.normal_pools()
		.running_clock()
		.with_flow(|flow| flow.register_operator::<GatedPassThrough>())
		.memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { k: utf8, v: int64 }");
	db.admin(&format!(
		"CREATE DEFERRED VIEW app::v {{ k: utf8, v: int64 }} AS {{ FROM app::t APPLY gated_pass_through{{ gate: '{GATE}' }} }}"
	));
	let sub = db
		.ephemeral_subscribe_as_root(
			"FROM app::v",
			Params::None,
			EphemeralSubscriptionRows {
				hydrate: Some(HydrateRows::new(100)),
				rows_max: None,
			},
		)
		.expect("subscribe to the view");
	db.caught_up().expect("the flow catches up after the subscribe");
	sub.drain(usize::MAX);

	set_gate(GATE, false);
	for v in 1..=3 {
		db.command(&format!("INSERT app::t [{{ k: 'a', v: {v} }}]"));
	}
	let entered = db
		.progress()
		.reader()
		.await_until(SETTLE, |_| Ok(gate(GATE).entered))
		.expect("the gate probe never errs");
	assert!(entered, "precondition: the flow holds the first write at the gate");
	let opener = thread::spawn(|| {
		thread::sleep(HELD.to_std());
		set_gate(GATE, true);
	});

	db.stop();
	opener.join().expect("the gate opens");

	let delivered: usize = sub.drain(usize::MAX).iter().map(|result_set| result_set.row_count()).sum();
	assert_eq!(
		delivered, 3,
		"every write the caller was told succeeded must reach the subscriber through the view"
	);
}
