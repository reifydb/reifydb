// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::{GrpcClient, WireFormat};

use super::{
	FEED, LONG_LEASE, ROOT_TOKEN, SHORT_LEASE, attempt, await_counters, await_no_consumer, close_code, connect,
	ended, id, ids, insert, live_consumer, next, only, options, run,
};
use crate::proxy::TcpProxy;

#[test]
fn cancel_ends_the_consumer_and_sends_no_acknowledge() {
	// Cancel must never acknowledge, even a marked record, and must end the handle or it waits forever.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		let batch = next(&mut consumer).await;
		batch.mark_accept(only(&batch));

		ctx.root.durable_cancel(&[&consumer]).await.unwrap();

		ended(&mut consumer).await;
		assert_eq!(close_code(&consumer), None, "a cancel is not a server close");
		assert_eq!(live_consumer(&ctx.root, "feed").await, None);
		insert(&ctx.root, &[2]).await;
		let after = await_counters(&ctx.root, "feed", |counters| counters.depth == 1).await;
		assert_eq!((after.in_flight, after.done), (1, 0), "row 1 must stay leased and unsettled");
		assert!(consumer.durable_recv().await.is_none(), "a cancelled consumer receives nothing more");
	});
}

#[test]
fn dropping_the_subscription_closes_an_idle_consumer_with_dsubs_005() {
	// The close must carry its reason, otherwise a dropped subscription looks like a lost connection.
	run(|ctx| async move {
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		assert_eq!(live_consumer(&ctx.root, "feed").await.as_deref(), Some("d-1"));

		ctx.root.admin("drop durable subscription app::feed", None).await.unwrap();

		ended(&mut consumer).await;
		assert_eq!(close_code(&consumer), Some("DSUBS_005"));
	});
}

#[test]
fn dropping_the_subscription_closes_a_consumer_that_holds_a_batch() {
	// With a batch in flight the drop must show at settle time: tokens come back stale, then the close.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		let batch = next(&mut consumer).await;
		let record = only(&batch);

		ctx.root.admin("drop durable subscription app::feed", None).await.unwrap();
		batch.mark_accept(record);
		let stale = ctx.root.durable_acknowledge(&batch).await.unwrap();

		assert_eq!(stale, [record.token.clone()]);
		ended(&mut consumer).await;
		assert_eq!(close_code(&consumer), Some("DSUBS_005"));
	});
}

#[test]
fn a_second_consume_takes_over_and_closes_the_first_with_dsubs_006() {
	// One live consumer per subscription: the first handle must end with the take over as its reason.
	run(|ctx| async move {
		let first_client = connect(ctx.port).await;
		let second_client = connect(ctx.port).await;
		let mut first = first_client.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		let mut second = second_client.durable_consume(FEED, "w2", options(1, LONG_LEASE)).await.unwrap();

		ended(&mut first).await;
		assert_eq!(close_code(&first), Some("DSUBS_006"));
		insert(&ctx.root, &[1]).await;
		assert_eq!(ids(&next(&mut second).await), [1]);
	});
}

#[test]
fn a_lost_connection_ends_the_consumer_and_nothing_consumes_again_on_its_own() {
	// Without ending the handle the loss stays hidden; a silent re-consume must never happen.
	run(|ctx| async move {
		let proxy = TcpProxy::start(ctx.port).await;
		let mut client =
			GrpcClient::connect(&format!("http://{}", proxy.addr()), WireFormat::Rbcf).await.unwrap();
		client.authenticate(ROOT_TOKEN);
		insert(&ctx.root, &[1]).await;
		let mut consumer = client.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();
		let lost = next(&mut consumer).await;
		assert_eq!((id(only(&lost)), attempt(only(&lost))), (1, 1));

		proxy.kill();

		ended(&mut consumer).await;
		assert_eq!(close_code(&consumer), Some("CONNECTION_LOST"));
		await_no_consumer(&ctx.root, "feed").await;
		assert!(consumer.durable_recv().await.is_none(), "the ended handle must stay ended");
		// The first lease has run out here, so a consumer opened behind the caller's back would show now.
		await_counters(&ctx.root, "feed", |counters| counters.depth == 1 && counters.in_flight == 0).await;
		assert_eq!(live_consumer(&ctx.root, "feed").await, None);

		let mut again = client.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();
		let redelivered = next(&mut again).await;
		assert_eq!((id(only(&redelivered)), attempt(only(&redelivered))), (1, 2));
	});
}
