// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{Params, WithSubsystem, testing::db::TestDb};
use reifydb_core::{
	interface::{
		catalog::{
			ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
			flow::OperatorId,
			id::ephemeral_subscription::EphemeralSubscriptionId,
		},
		store::WalkStep,
	},
	key::operator::state::{GroupStateKey, OperatorStateKey},
};
use reifydb_engine::ephemeral_subscription::EphemeralSubscriptionServiceRef;
use reifydb_store_operator::api::StateRead;
use reifydb_value::value::{duration::Duration, identity::IdentityId};

fn ephemeral_subscription_id(outcome: EphemeralSubscribeOutcome) -> EphemeralSubscriptionId {
	match outcome {
		EphemeralSubscribeOutcome::Local {
			id,
		} => id,
		EphemeralSubscribeOutcome::Remote {
			address,
			..
		} => panic!("expected a local subscription, got a remote one at {}", address),
	}
}

fn held(db: &TestDb) -> Vec<(OperatorId, GroupStateKey, Vec<u8>)> {
	let store = db.engine().operator_state();
	let mut rows = Vec::new();
	for operator in store.stored_operators().unwrap() {
		for row in store.walk(OperatorStateKey::node_range(operator), WalkStep::of(64)) {
			let (key, row) = row.unwrap();
			rows.push((operator, key, row.bytes().to_vec()));
		}
	}
	rows
}

#[test]
fn dropping_an_ephemeral_subscription_leaves_a_views_operator_state_intact() {
	// A view's operators and a subscription's both number from 1, so an unsubscribe that drops state by operator id
	// alone resets the view's limit.
	let timeout = Duration::from_seconds_const(10);
	let db = TestDb::builder().running_clock().memory(|builder| builder.with_flow(|f| f));
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32 }");
	db.admin("CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t TAKE 2 MAP { id } }");

	db.command("INSERT app::t [{id: 1}, {id: 2}]");
	assert!(db.await_all_flows(timeout), "the view must catch up before the subscription exists");
	assert_eq!(db.row_count("FROM app::v"), 2, "precondition: the view is at its limit");

	let resident = held(&db);
	assert!(!resident.is_empty(), "precondition: the view's operators hold state to lose");

	let outcome = db
		.engine()
		.ephemeral_subscribe_as(
			IdentityId::root(),
			"FROM app::t MAP { id }",
			Params::None,
			EphemeralSubscribeOptions::default(),
		)
		.expect("subscribe as root");
	let id = ephemeral_subscription_id(outcome);
	let dropped = db
		.engine()
		.ioc()
		.resolve::<EphemeralSubscriptionServiceRef>()
		.expect("resolve subscription service")
		.unregister_ephemeral_subscription(&id)
		.expect("unsubscribe");
	assert!(dropped, "the subscription was just created, so unsubscribing must find and drop it");

	assert_eq!(
		held(&db),
		resident,
		"no insert ran between the two reads, so any drop here is the unsubscribe taking the view's state"
	);

	db.command("INSERT app::t [{id: 3}]");
	assert!(db.await_all_flows(timeout), "the view must observe the post-unsubscribe insert");

	assert_eq!(
		db.row_count("FROM app::v"),
		2,
		"the view's take state must survive the unsubscribe, otherwise the limit resets and row 3 is admitted"
	);
}
