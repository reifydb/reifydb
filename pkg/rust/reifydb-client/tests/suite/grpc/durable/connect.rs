// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::DurableConsumeOptions;
use reifydb_value::value::duration::Duration;

use super::{FEED, LONG_LEASE, allow_connect, connect_as, create_user, ids, insert, live_consumer, next, options, run};

#[test]
fn consume_without_a_connect_policy_is_refused_with_policy_002() {
	// Deny by default: without a connect policy a plain identity must be refused with the policy error.
	run(|ctx| async move {
		create_user(&ctx.root, "alice", "alice-token").await;
		let alice = connect_as(ctx.port, "alice-token").await;

		let refusal = match alice.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await {
			Ok(_) => panic!("a consume without a connect policy must be refused"),
			Err(refusal) => refusal,
		};
		assert_eq!(refusal.0.code, "POLICY_002", "{}", refusal.0.message);
		assert_eq!(live_consumer(&ctx.root, "feed").await, None);

		allow_connect(&ctx.root, "feed").await;
		let mut consumer = alice.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		insert(&ctx.root, &[1]).await;
		assert_eq!(ids(&next(&mut consumer).await), [1]);
	});
}

#[test]
fn an_invalid_consume_request_is_refused_before_a_consumer_exists() {
	// The grpc layer must refuse what the ws layer refuses, with the same code, and register nothing.
	run(|ctx| async move {
		let refused = [
			("", options(1, LONG_LEASE)),
			("w1", options(0, LONG_LEASE)),
			("w1", options(1, Duration::zero())),
		];
		for (worker, options) in refused {
			let refusal = match ctx.root.durable_consume(FEED, worker, options.clone()).await {
				Ok(_) => panic!("worker '{worker}' with {options:?} must be refused"),
				Err(refusal) => refusal,
			};
			assert_eq!(refusal.0.code, "INVALID_REQUEST", "{}", refusal.0.message);
		}
		assert_eq!(live_consumer(&ctx.root, "feed").await, None);
	});
}

#[test]
fn consume_of_a_missing_subscription_is_refused_with_ca_142() {
	// A missing subscription must be refused at consume time, not as a stream that never delivers.
	run(|ctx| async move {
		let refusal =
			match ctx.root.durable_consume("app::missing", "w1", DurableConsumeOptions::default()).await {
				Ok(_) => panic!("a missing subscription must be refused"),
				Err(refusal) => refusal,
			};
		assert_eq!(refusal.0.code, "CA_142", "{}", refusal.0.message);
	});
}
