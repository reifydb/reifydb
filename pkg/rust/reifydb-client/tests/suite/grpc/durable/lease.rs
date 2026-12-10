// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use super::{
	FEED, LONG_LEASE, SHORT_LEASE, attempt, await_no_consumer, connect, id, insert, item, live_consumer, next,
	nothing_within, only, options, run,
};

#[test]
fn an_extended_lease_is_not_delivered_again_while_it_holds() {
	// Without the extend the row returns at about 650ms (lease 500 + sweep 50 + backoff 100); margin 850ms.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();

		let first = next(&mut consumer).await;
		assert_eq!(id(only(&first)), 1);
		let stale = ctx.root.durable_extend(&first, Duration::from_seconds_const(5)).await.unwrap();
		assert!(stale.is_empty(), "{stale:?}");

		nothing_within(&mut consumer, Duration::from_milliseconds_const(1500)).await;
	});
}

#[test]
fn a_lease_that_runs_out_is_delivered_again() {
	// Control for the extend test: without it the silence there could be a consumer that never redelivers.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();

		let first = next(&mut consumer).await;
		let again = next(&mut consumer).await;

		assert_eq!(id(only(&again)), 1);
		assert_eq!(attempt(only(&again)), attempt(only(&first)) + 1);
	});
}

#[test]
fn a_zero_extension_is_refused_as_an_invalid_request() {
	// A zero `by` must be refused before it reaches the queue, with the same code the ws layer uses.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		let first = next(&mut consumer).await;

		let refusal = ctx.root.durable_extend(&first, Duration::zero()).await.unwrap_err();

		assert_eq!(refusal.0.code, "INVALID_REQUEST", "{}", refusal.0.message);
	});
}

#[test]
fn after_the_stream_is_dropped_a_new_consumer_gets_the_unacknowledged_records_again() {
	// At least once: an unsettled batch must reach the next consumer after its lease, with a higher attempt.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let first_client = connect(ctx.port).await;
		let mut first = first_client.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();
		let lost = next(&mut first).await;
		assert_eq!((id(only(&lost)), attempt(only(&lost))), (1, 1));
		drop(first);

		let second_client = connect(ctx.port).await;
		let mut second = second_client.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();
		let again = next(&mut second).await;

		assert_eq!(id(only(&again)), 1);
		assert_eq!(item(only(&again)), item(only(&lost)));
		assert_eq!(attempt(only(&again)), 2);
	});
}

#[test]
fn dropping_the_handle_closes_an_idle_consumer_on_the_server() {
	// An idle consumer never delivers, so only the ended stream itself can tell the server it is gone.
	run(|ctx| async move {
		let consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		assert_eq!(live_consumer(&ctx.root, "feed").await.as_deref(), Some("d-1"));

		drop(consumer);

		await_no_consumer(&ctx.root, "feed").await;
	});
}
