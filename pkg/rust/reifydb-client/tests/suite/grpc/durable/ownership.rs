// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::grpc::generated::{
	DurableSubscriptionAcknowledgeRequest, DurableSubscriptionCancelRequest, reify_db_client::ReifyDbClient,
};
use reifydb_value::value::duration::Duration;
use tonic::{Request, transport::Channel};

use super::{
	FEED, LONG_LEASE, ROOT_TOKEN, SHORT_LEASE, accept_all, allow_connect, attempt, await_counters, connect_as,
	counters, create_user, id, ids, insert, live_consumer, next, only, options, run, url,
};

const FOREIGN_CONNECTION: &str = "0198c1f0-0000-7000-8000-000000000000";

async fn raw_client(port: u16) -> ReifyDbClient<Channel> {
	// The client hides the connection id, so a wrong one can only be sent through the generated stub.
	ReifyDbClient::new(Channel::from_shared(url(port)).unwrap().connect().await.unwrap())
}

fn as_root<T>(message: T) -> Request<T> {
	let mut request = Request::new(message);
	request.metadata_mut().insert("authorization", format!("Bearer {ROOT_TOKEN}").parse().unwrap());
	request
}

#[test]
fn an_acknowledge_with_a_wrong_connection_id_settles_nothing() {
	// The consumer id alone repeats on every stream, so without the connection id any caller could settle it.
	run(|ctx| async move {
		insert(&ctx.root, &[1]).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		let batch = next(&mut consumer).await;
		let token = only(&batch).token.clone();
		let mut raw = raw_client(ctx.port).await;

		for connection_id in [FOREIGN_CONNECTION, "not-a-connection", ""] {
			let stale = raw
				.durable_subscription_acknowledge(as_root(DurableSubscriptionAcknowledgeRequest {
					connection_id: connection_id.to_string(),
					consumer_id: consumer.durable_consumer_id().to_string(),
					accept: vec![token.clone()],
					release: Vec::new(),
					reject: Vec::new(),
				}))
				.await
				.unwrap()
				.into_inner()
				.stale;
			assert_eq!(stale, [token.clone()], "connection id '{connection_id}'");
		}
		let after = counters(&ctx.root, "feed").await;
		assert_eq!((after.done, after.in_flight), (0, 1), "nothing may be settled");

		accept_all(&ctx.root, &batch).await;
		assert_eq!(await_counters(&ctx.root, "feed", |counters| counters.done == 1).await.in_flight, 0);
	});
}

#[test]
fn an_acknowledge_from_another_identity_settles_nothing() {
	// The ids travel in clear on the wire, so they must not be enough to settle another identity's batch.
	run(|ctx| async move {
		create_user(&ctx.root, "alice", "alice-token").await;
		allow_connect(&ctx.root, "feed").await;
		let alice = connect_as(ctx.port, "alice-token").await;
		insert(&ctx.root, &[1]).await;
		let mut consumer = alice.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();
		let batch = next(&mut consumer).await;
		let record = only(&batch);
		batch.mark_accept(record);

		let stale = ctx.root.durable_acknowledge(&batch).await.unwrap();

		assert_eq!(stale, [record.token.clone()]);
		let after = counters(&ctx.root, "feed").await;
		assert_eq!((after.done, after.in_flight), (0, 1), "nothing may be settled");

		let stale = alice.durable_acknowledge(&batch).await.unwrap();
		assert!(stale.is_empty(), "the consuming identity must still settle its batch: {stale:?}");
		assert_eq!(await_counters(&ctx.root, "feed", |counters| counters.done == 1).await.in_flight, 0);
	});
}

#[test]
fn an_extend_from_another_identity_extends_nothing() {
	// A foreign extend must not hold a lease, so the record still returns when its own lease runs out.
	run(|ctx| async move {
		create_user(&ctx.root, "alice", "alice-token").await;
		allow_connect(&ctx.root, "feed").await;
		let alice = connect_as(ctx.port, "alice-token").await;
		insert(&ctx.root, &[1]).await;
		let mut consumer = alice.durable_consume(FEED, "w1", options(1, SHORT_LEASE)).await.unwrap();
		let first = next(&mut consumer).await;

		let stale = ctx.root.durable_extend(&first, Duration::from_seconds_const(60)).await.unwrap();

		assert_eq!(stale, [only(&first).token.clone()]);
		let again = next(&mut consumer).await;
		assert_eq!((id(only(&again)), attempt(only(&again))), (1, 2));
	});
}

#[test]
fn a_cancel_from_another_identity_or_connection_leaves_the_consumer_running() {
	// A cancel that is not the consumer's own must be a no-op, or anyone could stop a foreign consumer.
	run(|ctx| async move {
		create_user(&ctx.root, "alice", "alice-token").await;
		allow_connect(&ctx.root, "feed").await;
		let alice = connect_as(ctx.port, "alice-token").await;
		let mut consumer = alice.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		ctx.root.durable_cancel(&[&consumer]).await.unwrap();
		let cancelled = raw_client(ctx.port)
			.await
			.durable_subscription_cancel(as_root(DurableSubscriptionCancelRequest {
				connection_id: FOREIGN_CONNECTION.to_string(),
				consumer_id: consumer.durable_consumer_id().to_string(),
			}))
			.await
			.unwrap()
			.into_inner();

		assert_eq!(cancelled.consumer_id, "d-1");
		assert_eq!(live_consumer(&ctx.root, "feed").await.as_deref(), Some("d-1"));
		insert(&ctx.root, &[1]).await;
		assert_eq!(ids(&next(&mut consumer).await), [1]);
	});
}
