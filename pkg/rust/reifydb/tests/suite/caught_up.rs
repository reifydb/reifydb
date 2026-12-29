// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{Database, EphemeralSubscription, WithSubsystem, embedded};
use reifydb_codec::result_set::ResultSet;
use reifydb_model::interface::catalog::ephemeral_subscription::EphemeralSubscriptionRows;
use reifydb_value::{params::Params, value::ephemeral_subscription::hydrate_rows::HydrateRows};

const ROUNDS: i32 = 2000;

fn with_deferred_view() -> Database {
	let db = embedded::memory().with_flow(|flow| flow).build().expect("threaded database builds");
	db.admin_as_root("CREATE NAMESPACE app", Params::None).expect("create namespace");
	db.admin_as_root("CREATE TABLE app::t { id: int32, val: int32 }", Params::None).expect("create table");
	db.admin_as_root(
		"CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t MAP { id, val } }",
		Params::None,
	)
	.expect("create deferred view");
	db
}

fn row_count(sub: &EphemeralSubscription) -> usize {
	let result_sets: Vec<ResultSet> = sub.drain(usize::MAX);
	result_sets.iter().map(|f| f.row_count()).sum()
}

#[test]
fn caught_up_stages_deferred_view_rows_of_a_prior_write() {
	// The view rows land in a later commit than the write, so caught_up must cover that commit or a subscriber
	// reads nothing.
	let db = with_deferred_view();
	let sub = db
		.ephemeral_subscribe_as_root(
			"FROM app::v MAP { id, val }",
			Params::None,
			EphemeralSubscriptionRows {
				hydrate: Some(HydrateRows::new(100_000)),
				rows_max: None,
			},
		)
		.expect("subscribe");
	db.caught_up().expect("caught up after subscribe");
	sub.drain(usize::MAX);

	for id in 1..=ROUNDS {
		db.command_as_root(&format!("INSERT app::t [{{id: {id}, val: {id}}}]"), Params::None).expect("insert");
		db.caught_up().expect("caught up after insert");
		assert_eq!(row_count(&sub), 1, "write {id} must be staged for the subscriber when caught_up returns");
	}
}
