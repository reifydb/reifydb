// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_sub_subscription_durable::consumer::request::ConsumeOptions;
use reifydb_testing::prelude::*;
use reifydb_value::value::{duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount};

use crate::support::{FEED, FakeDelivery, LONG_LEASE, TIMEOUT, feed_ddl, harness, options};

const CONNECT_POLICY: &str =
	"create durable subscription policy feed_connect on app::feed { connect: { filter { true } } }";

#[test]
fn a_revoked_policy_closes_before_the_next_batch() {
	// The connect check at consume time is not enough: a consumer that stays connected for days would keep
	// reading after its access was taken away.
	let h = harness();
	let alice = h.alice();
	h.db.admin(CONNECT_POLICY);
	let connection = h.connection();
	let delivery = Arc::new(FakeDelivery::default());
	let consuming = h.try_consume(connection, alice, FEED, "w1", options(1, LONG_LEASE), delivery.clone()).unwrap();

	h.insert(&[1]);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	h.accept(connection, consuming.consumer, &first.tokens);
	h.db.idle_for_advancing(Duration::from_milliseconds_const(200));

	h.db.admin("drop durable subscription policy feed_connect");
	h.insert(&[2]);

	let reason = delivery.await_closed(&h.db, TIMEOUT);
	assert_eq!(reason.code, "DSUBS_008");
	assert_eq!(reason.cause.as_ref().map(|cause| cause.code.as_str()), Some("POLICY_002"));
	assert_eq!(delivery.batches().len(), 1, "row 2 must not reach an identity that may no longer connect");
	assert_eq!(h.counters("feed").in_flight, 0, "the revoked consumer must not lease row 2");
}

#[test]
fn connect_without_a_policy_is_refused() {
	// Deny by default, and a refused consume must leave nothing behind.
	let h = harness();
	let alice = h.alice();

	let refusal = h
		.try_consume(
			h.connection(),
			alice,
			FEED,
			"w1",
			options(1, LONG_LEASE),
			Arc::new(FakeDelivery::default()),
		)
		.unwrap_err();

	assert_eq!(refusal.code, "POLICY_002", "{}", refusal.message);
	assert_eq!(h.live_consumers(), 0);
}

#[test]
fn a_connect_policy_admits_a_plain_identity() {
	// The other half of deny by default: with the policy in place the same identity consumes.
	let h = harness();
	let alice = h.alice();
	h.db.admin(CONNECT_POLICY);
	let delivery = Arc::new(FakeDelivery::default());

	h.try_consume(h.connection(), alice, FEED, "w1", options(1, LONG_LEASE), delivery.clone()).unwrap();
	h.insert(&[1]);

	assert_eq!(delivery.await_batches(&h.db, 1, TIMEOUT)[0].ids, [1]);
	assert_eq!(h.consumers.consumer_stats()[0].identity, alice);
}

#[test]
fn the_seventeenth_consumer_is_refused() {
	// The cap bounds what one socket can pin; it must hold at exactly 16 and free a slot on cancel.
	let h = harness();
	for index in 2..=17 {
		h.db.admin(&feed_ddl(&format!("feed_{index}"), "100ms"));
	}
	let name = |index: usize| match index {
		1 => FEED.to_string(),
		other => format!("app::feed_{other}"),
	};
	let connection = h.connection();
	let live: Vec<_> = (1..=16).map(|index| h.consume(connection, &name(index), 1, LONG_LEASE)).collect();

	let refusal = h
		.try_consume(
			connection,
			IdentityId::root(),
			&name(17),
			"w1",
			options(1, LONG_LEASE),
			Arc::new(FakeDelivery::default()),
		)
		.unwrap_err();
	assert_eq!(refusal.code, "DSUBS_009", "{}", refusal.message);
	assert_eq!(refusal.message, "durable consumers on this connection 17 is over the limit of 16");
	assert_eq!(refusal.help.as_deref(), Some("cancel a consumer or use another connection"));
	assert_eq!(h.live_consumers(), 16);

	h.insert(&[1]);
	for (_, delivery) in &live {
		assert_eq!(
			delivery.await_batches(&h.db, 1, TIMEOUT)[0].ids,
			[1],
			"the 16 live consumers keep delivering"
		);
	}

	let (again, _) = h.consume(connection, FEED, 1, LONG_LEASE);
	assert_eq!(again.format(), "d-17", "a consume of a subscription this connection holds is a take over");
	assert_eq!(h.live_consumers(), 16);

	h.consumers.cancel(connection, &[live[1].0]);
	let (seventeenth, _) = h.consume(connection, &name(17), 1, LONG_LEASE);
	assert_eq!(seventeenth.format(), "d-18", "consumer ids are never reused on a connection");
}

#[test]
fn a_missing_subscription_is_ca_142() {
	// The lookup comes before the policy check, so "does not exist" is not reported as "not allowed".
	let h = harness();
	let alice = h.alice();

	for subscription in ["app::nope", "nope::feed", "feed"] {
		let refusal = h
			.try_consume(
				h.connection(),
				alice,
				subscription,
				"w1",
				options(1, LONG_LEASE),
				Arc::new(FakeDelivery::default()),
			)
			.unwrap_err();
		assert_eq!(refusal.code, "CA_142", "{subscription}: {}", refusal.message);
	}
	assert_eq!(h.live_consumers(), 0);
}

#[test]
fn a_batch_or_lease_over_the_max_is_refused() {
	// A silent clamp would hand the consumer a smaller batch or a shorter lease than it believes it has.
	let h = harness();
	let over_batch = ConsumeOptions {
		batch: Some(ClaimCount::new(10_001)),
		lease_ttl: None,
	};
	let over_lease = ConsumeOptions {
		batch: None,
		lease_ttl: Some(Duration::from_hours_const(2)),
	};

	for (options, what) in [(over_batch, "batch 10001"), (over_lease, "lease_ttl ")] {
		let refusal = h
			.try_consume(
				h.connection(),
				IdentityId::root(),
				FEED,
				"w1",
				options,
				Arc::new(FakeDelivery::default()),
			)
			.unwrap_err();
		assert_eq!(refusal.code, "DSUBS_009", "{}", refusal.message);
		assert!(refusal.message.starts_with(what), "{}", refusal.message);
	}
	assert_eq!(h.live_consumers(), 0);
}

#[test]
fn a_consume_without_options_uses_the_configured_defaults() {
	// The defaults are the D58 keys, read at consume time: 100 records and a 30 s lease.
	let h = harness();
	let ids: Vec<i32> = (1..=120).collect();
	h.insert(&ids);
	let connection = h.connection();
	let delivery = Arc::new(FakeDelivery::default());
	let before = h.db.engine().clock().now();

	let consuming = h
		.try_consume(connection, IdentityId::root(), FEED, "w1", ConsumeOptions::default(), delivery.clone())
		.unwrap();

	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(first.ids.len(), 100);
	let lease = first.deadlines[0].saturating_duration_since(before);
	assert!(
		lease >= Duration::from_seconds_const(30) && lease < Duration::from_seconds_const(40),
		"the default lease is 30 s, got {lease}"
	);

	let refusal = h
		.extend(connection, consuming.consumer, &first.tokens[..1], Duration::from_hours_const(2))
		.unwrap_err();
	assert_eq!(refusal.code, "DSUBS_009", "{}", refusal.message);
	assert!(refusal.message.starts_with("extend by "), "{}", refusal.message);
}
