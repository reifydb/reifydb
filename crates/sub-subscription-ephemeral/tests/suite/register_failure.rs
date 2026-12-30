// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::Params;
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_model::interface::catalog::{
	ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
	id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_sub_subscription_ephemeral::subsystem::EphemeralSubscriptionSubsystem;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::identity::IdentityId;

fn listed(db: &TestDb, id: EphemeralSubscriptionId) -> usize {
	db.row_count(&format!("FROM system::subscriptions FILTER {{ id == {} }}", id.0))
}

#[test]
fn a_failed_worker_registration_leaves_no_ephemeral_subscription_behind() {
	// A failed subscribe returns no id, so any store entry it leaves can never be unregistered by anyone.
	let db = TestDb::builder().running_clock().memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::keep { id: int32 }");
	db.admin("CREATE TABLE app::gone { id: int32 }");

	let engine = db.engine();
	let store = db
		.subsystem::<EphemeralSubscriptionSubsystem>()
		.expect("subscription subsystem present")
		.store()
		.clone();

	let healthy = match engine
		.ephemeral_subscribe_as(
			IdentityId::root(),
			"FROM app::keep",
			Params::None,
			EphemeralSubscribeOptions::default(),
		)
		.expect("subscribe to a live table")
	{
		EphemeralSubscribeOutcome::Local {
			id,
		} => id,
		EphemeralSubscribeOutcome::Remote {
			address,
			..
		} => panic!("expected a local subscription, got a remote one at {}", address),
	};
	assert_eq!(
		listed(&db, healthy),
		1,
		"precondition: without a listed healthy id the leak check below is vacuous"
	);

	let failed = EphemeralSubscriptionId(healthy.0 + 1);
	let mut txn = engine.begin_query(IdentityId::root()).expect("begin query");
	db.admin("DROP TABLE app::gone");
	let result = engine.executor().ephemeral_subscribe(
		&mut txn,
		"FROM app::gone",
		Params::None,
		EphemeralSubscribeOptions::default(),
	);
	drop(txn);

	let err =
		result.err().expect("the worker reads the latest catalog, so the dropped table must fail registration");
	assert!(
		err.0.message.contains("not found in catalog"),
		"precondition: the failure must come from the worker's catalog read, not the snapshot compile: {}",
		err.0.message
	);

	assert!(!store.contains(&failed), "a failed registration must not leave its id in the subscription store");
	assert_eq!(listed(&db, failed), 0, "a failed registration must never be listed in system::subscriptions");
}
