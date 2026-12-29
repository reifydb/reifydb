// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_client::{ReconnectOptions, WireFormat, WsClient, WsClientOptions, reconnect_attempts::ReconnectAttempts};
use tokio::{sync::mpsc, time::timeout};

use super::{
	FEED, LONG_LEASE, SHORT_LEASE, TIMEOUT, attempt, await_counters, close_code, connect, ended, id, ids, insert,
	live_consumer, next, only, options, run,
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

		ctx.root.durable_cancel(&[consumer.durable_consumer_id()]).await.unwrap();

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
		let first_client = connect(ctx.port, WireFormat::Results).await;
		let second_client = connect(ctx.port, WireFormat::Results).await;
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
	// Without ending the handle, a reconnect would hide the loss; a silent re-consume must never happen.
	run(|ctx| async move {
		let proxy = TcpProxy::start(ctx.port).await;
		let (reconnected_tx, mut reconnected_rx) = mpsc::unbounded_channel();
		let reconnect = ReconnectOptions {
			reconnect_delay_ms: 20,
			reconnect_attempts_max: ReconnectAttempts::new(20),
			on_reconnect: Some(Arc::new(move || {
				let _ = reconnected_tx.send(());
			})),
			..Default::default()
		};
		let mut client = WsClient::connect_with_options(
			&proxy.ws_url(),
			WsClientOptions {
				format: WireFormat::Results,
				reconnect,
			},
		)
		.await
		.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();
		insert(&ctx.root, &[1]).await;
		let mut consumer = client.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();
		let lost = next(&mut consumer).await;
		assert_eq!((id(only(&lost)), attempt(only(&lost))), (1, 1));

		proxy.kill();

		ended(&mut consumer).await;
		assert_eq!(close_code(&consumer), Some("CONNECTION_LOST"));
		timeout(TIMEOUT.to_std(), reconnected_rx.recv()).await.expect("the client must reconnect").unwrap();
		// The query runs on the new socket, so it must see anything a reconnect sent on its own.
		assert_eq!(live_consumer(&client, "feed").await, None);
		assert!(consumer.durable_recv().await.is_none(), "the ended handle must stay ended");

		let mut again = client.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();
		let redelivered = next(&mut again).await;
		assert_eq!((id(only(&redelivered)), attempt(only(&redelivered))), (1, 2));
	});
}
