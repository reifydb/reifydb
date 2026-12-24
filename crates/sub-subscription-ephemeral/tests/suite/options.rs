// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::Params;
use reifydb_model::interface::catalog::{
	ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome, HydrationConfig},
	id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_sub_subscription_ephemeral::subsystem::EphemeralSubscriptionSubsystem;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows, identity::IdentityId},
};

fn make_db() -> TestDb {
	let db = TestDb::builder().running_clock().memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32 }");
	db
}

fn ephemeral_subscribe(
	db: &TestDb,
	query: &str,
	options: EphemeralSubscribeOptions,
) -> Result<EphemeralSubscribeOutcome, ValueError> {
	db.engine().ephemeral_subscribe_as(IdentityId::root(), query, Params::None, options)
}

fn rejection(db: &TestDb, query: &str, options: EphemeralSubscribeOptions) -> Diagnostic {
	ephemeral_subscribe(db, query, options).err().expect("expected the subscription to be rejected").diagnostic()
}

fn extract_sub_id(outcome: EphemeralSubscribeOutcome) -> EphemeralSubscriptionId {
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

fn active_ephemeral_subscriptions(db: &TestDb) -> Vec<EphemeralSubscriptionId> {
	let subsystem = db.subsystem::<EphemeralSubscriptionSubsystem>().expect("subscription subsystem present");
	subsystem.store().active_ephemeral_subscriptions()
}

fn rows_max(rows_max: Option<u64>) -> EphemeralSubscribeOptions {
	EphemeralSubscribeOptions {
		hydration: HydrationConfig {
			enabled: true,
			rows_max: rows_max.map(HydrationRows::new),
		},
		..EphemeralSubscribeOptions::default()
	}
}

#[test]
fn a_rows_max_of_zero_is_rejected_and_registers_no_ephemeral_subscription() {
	// A zero cap hydrates nothing while looking like a success, so it must be refused before anything registers.
	let db = make_db();

	let diag = rejection(&db, "from app::t", rows_max(Some(0)));

	assert_eq!(diag.code, "ESUBS_007", "expected ESUBS_007, got {:?}: {}", diag.code, diag.message);
	assert!(
		active_ephemeral_subscriptions(&db).is_empty(),
		"a rejected subscribe must not leave a subscription registered"
	);
}

#[test]
fn a_negative_throttle_is_rejected() {
	// A negative throttle has no meaning as a delivery interval, so it must never reach a live subscription.
	let db = make_db();
	let options = EphemeralSubscribeOptions {
		throttle: Some(Duration::from_milliseconds(-1).unwrap()),
		..EphemeralSubscribeOptions::default()
	};

	let diag = rejection(&db, "from app::t", options);

	assert_eq!(diag.code, "ESUBS_008", "expected ESUBS_008, got {:?}: {}", diag.code, diag.message);
	assert!(
		active_ephemeral_subscriptions(&db).is_empty(),
		"a rejected subscribe must not leave a subscription registered"
	);
}

#[test]
fn a_negative_linger_is_rejected() {
	// A negative linger has no meaning as a wait, so it must never reach a live subscription.
	let db = make_db();
	let options = EphemeralSubscribeOptions {
		linger: Some(Duration::from_milliseconds(-1).unwrap()),
		..EphemeralSubscribeOptions::default()
	};

	let diag = rejection(&db, "from app::t", options);

	assert_eq!(diag.code, "ESUBS_009", "expected ESUBS_009, got {:?}: {}", diag.code, diag.message);
	assert!(
		active_ephemeral_subscriptions(&db).is_empty(),
		"a rejected subscribe must not leave a subscription registered"
	);
}

#[test]
fn a_zero_throttle_and_a_zero_linger_are_accepted() {
	// Zero is the non-negative boundary, so a check that also refuses zero breaks unthrottled delivery.
	let db = make_db();
	let options = EphemeralSubscribeOptions {
		throttle: Some(Duration::zero()),
		linger: Some(Duration::zero()),
		..EphemeralSubscribeOptions::default()
	};

	let id = extract_sub_id(
		ephemeral_subscribe(&db, "from app::t", options).expect("zero throttle and linger must be accepted"),
	);

	assert!(
		active_ephemeral_subscriptions(&db).contains(&id),
		"an accepted subscribe must register its subscription"
	);
}

#[test]
fn a_rows_max_of_one_is_accepted() {
	// One is the smallest valid cap, so a check written as max_rows <= 1 would refuse it.
	let db = make_db();

	let id = extract_sub_id(
		ephemeral_subscribe(&db, "from app::t", rows_max(Some(1))).expect("max_rows of one must be accepted"),
	);

	assert!(
		active_ephemeral_subscriptions(&db).contains(&id),
		"an accepted subscribe must register its subscription"
	);
}

#[test]
fn a_statement_that_is_not_a_query_is_rejected() {
	// A subscribe that accepts a DML statement turns the subscription endpoint into a write path.
	let db = make_db();

	let diag = rejection(&db, "INSERT app::t [{id: 1}]", EphemeralSubscribeOptions::default());

	assert_eq!(diag.code, "ESUBS_010", "expected ESUBS_010, got {:?}: {}", diag.code, diag.message);
	assert!(
		active_ephemeral_subscriptions(&db).is_empty(),
		"a rejected subscribe must not leave a subscription registered"
	);
	assert_eq!(db.row_count("from app::t"), 0, "a rejected subscribe must not have executed the INSERT");
}
