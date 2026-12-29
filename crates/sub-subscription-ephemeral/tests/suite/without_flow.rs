// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::Params;
use reifydb_model::interface::catalog::ephemeral_subscription::EphemeralSubscriptionRows;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(10);

#[test]
fn an_ephemeral_subscription_over_a_table_delivers_while_flow_is_offline() {
	// The ephemeral subsystem reads the commit queue itself; a hidden need for flow would make the hatch drop
	// pushes.
	let db = TestDb::builder().running_clock().without_flow().memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32 }");

	let subscription = db
		.ephemeral_subscribe_as_root(
			"FROM app::t MAP { id }",
			Params::None,
			EphemeralSubscriptionRows::default(),
		)
		.unwrap_or_else(|err| panic!("a subscription over a table needs no flow subsystem: {err}"));
	db.await_ephemeral_subscriptions_completion(TIMEOUT);
	subscription.drain(usize::MAX);

	db.command("INSERT app::t [{ id: 1 }]");
	db.await_ephemeral_subscriptions_completion(TIMEOUT);

	let delivered: usize = subscription.drain(usize::MAX).iter().map(|result_set| result_set.row_count()).sum();
	assert_eq!(delivered, 1, "the one row written after the subscribe must be pushed to the subscriber");
}
