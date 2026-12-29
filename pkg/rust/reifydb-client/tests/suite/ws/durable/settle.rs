// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::WireFormat;

use super::{
	FEED, LONG_LEASE, QUIET, accept_all, attempt, await_counters, connect, counters, feed_ddl, id, ids, insert,
	item, next, nothing_within, only, options, run,
};

#[test]
fn accepting_a_batch_brings_the_next_one() {
	// The lease outlives the test, so without the accept reaching the server row 2 never arrives.
	run(|ctx| async move {
		insert(&ctx.root, &[1, 2]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		assert_eq!(consumer.durable_consumer_id(), "d-1");

		let first = next(&mut consumer).await;
		assert_eq!(ids(&first), [1]);
		accept_all(&ctx.root, &first).await;

		let second = next(&mut consumer).await;
		assert_eq!(ids(&second), [2]);
		assert_eq!(attempt(only(&second)), 1);
		assert_eq!(await_counters(&ctx.root, "feed", |counters| counters.done == 1).await.in_flight, 1);
	});
}

#[test]
fn without_an_acknowledge_no_second_batch_arrives() {
	// A second push before the first batch is settled must never happen, or a slow client holds two batches.
	run(|ctx| async move {
		insert(&ctx.root, &[1, 2]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		let first = next(&mut consumer).await;
		assert_eq!(ids(&first), [1]);
		await_counters(&ctx.root, "feed", |counters| counters.depth == 1 && counters.in_flight == 1).await;

		nothing_within(&mut consumer, QUIET).await;
		assert_eq!(counters(&ctx.root, "feed").await.done, 0);
	});
}

#[test]
fn unmarked_records_are_not_acknowledged() {
	// Only a mark settles a record; otherwise row 2 counts as done and row 3 is pushed too early.
	run(|ctx| async move {
		insert(&ctx.root, &[1, 2]).await;
		await_counters(&ctx.root, "feed", |counters| counters.depth == 2).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(2, LONG_LEASE)).await.unwrap();

		let batch = next(&mut consumer).await;
		assert_eq!(ids(&batch), [1, 2]);
		let first = batch.iter().next().unwrap();
		batch.mark_accept(first);
		let stale = ctx.root.durable_acknowledge(&batch).await.unwrap();
		assert!(stale.is_empty(), "{stale:?}");

		insert(&ctx.root, &[3]).await;
		let settled =
			await_counters(&ctx.root, "feed", |counters| counters.done == 1 && counters.depth == 1).await;
		assert_eq!(settled.in_flight, 1, "the unmarked record must stay leased");
		nothing_within(&mut consumer, QUIET).await;
	});
}

#[test]
fn a_released_record_is_delivered_again_with_a_higher_attempt() {
	// The lease outlives the test, so the same item must come back through the release alone, as attempt 2.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		let first = next(&mut consumer).await;
		let record = only(&first);
		assert_eq!((id(record), attempt(record)), (1, 1));
		first.mark_release(record);
		let stale = ctx.root.durable_acknowledge(&first).await.unwrap();
		assert!(stale.is_empty(), "{stale:?}");

		let again = next(&mut consumer).await;
		let retried = only(&again);
		assert_eq!(id(retried), 1);
		assert_eq!(item(retried), item(record), "the same queue item must be retried");
		assert_eq!(attempt(retried), 2);
		assert_ne!(retried.token, record.token, "a new claim must carry a new token");
	});
}

#[test]
fn a_rejected_record_is_dead_and_not_delivered_again() {
	// Reject must mean dead now: row 1 never comes back while later rows still flow.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		let first = next(&mut consumer).await;
		let record = only(&first);
		assert_eq!(id(record), 1);
		first.mark_reject(record);
		let stale = ctx.root.durable_acknowledge(&first).await.unwrap();
		assert!(stale.is_empty(), "{stale:?}");

		let dead = await_counters(&ctx.root, "feed", |counters| counters.dead == 1).await;
		assert_eq!((dead.depth, dead.in_flight, dead.done), (0, 0, 0));

		insert(&ctx.root, &[2]).await;
		let second = next(&mut consumer).await;
		assert_eq!(ids(&second), [2]);
		accept_all(&ctx.root, &second).await;
		// A release would bring row 1 back after the 100ms backoff, so it must stay silent for five times that.
		nothing_within(&mut consumer, QUIET).await;
		assert_eq!(counters(&ctx.root, "feed").await.dead, 1);
	});
}

#[test]
fn a_token_outside_the_batch_refuses_the_whole_acknowledge() {
	// A foreign token must refuse the whole request, otherwise the caller cannot tell what was settled.
	run(|ctx| async move {
		ctx.root.admin(&feed_ddl("other"), None).await.unwrap();
		insert(&ctx.root, &[1]).await;
		let client = connect(ctx.port, WireFormat::Results).await;
		let mut feed = client.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		let mut other = client.durable_consume("app::other", "w1", options(1, LONG_LEASE)).await.unwrap();

		let own = next(&mut feed).await;
		let foreign = next(&mut other).await;
		own.mark_accept(only(&own));
		own.mark_accept(only(&foreign));

		let refusal = client.durable_acknowledge(&own).await.unwrap_err();
		assert_eq!(refusal.0.code, "DSUBS_004", "{}", refusal.0.message);

		let after = counters(&ctx.root, "feed").await;
		assert_eq!((after.done, after.in_flight), (0, 1), "nothing may be settled");
		nothing_within(&mut feed, QUIET).await;
	});
}
