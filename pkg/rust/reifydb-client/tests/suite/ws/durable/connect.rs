// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::{WireFormat, WsClient};

use super::{
	FEED, LONG_LEASE, QUIET, allow_connect, close_code, connect_as, create_user, ended, ids, insert, live_consumer,
	next, nothing_within, options, query_only_port, run, url,
};

#[test]
fn consume_without_a_connect_policy_is_refused_with_policy_002() {
	// Deny by default: without a connect policy a plain identity must be refused with the policy error.
	run(|ctx| async move {
		create_user(&ctx.root, "alice", "alice-token").await;
		let alice = connect_as(ctx.port, WireFormat::Results, "alice-token").await;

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
fn a_query_only_connection_may_not_consume() {
	// Consuming settles queue items, so a query-only socket must never be allowed to do it.
	run(|ctx| async move {
		let port = query_only_port(ctx.acceptor.clone()).await;
		let client = connect_as(port, WireFormat::Results, "mysecrettoken").await;
		assert_eq!(client.query("map { v: 1 }", None).await.unwrap().len(), 1, "queries must still pass");

		let refusal = match client.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await {
			Ok(_) => panic!("a query-only connection must not consume"),
			Err(refusal) => refusal,
		};
		assert_eq!(refusal.0.code, "FORBIDDEN", "{}", refusal.0.message);
		let cancel = client.durable_cancel(&["d-1"]).await.unwrap_err();
		assert_eq!(cancel.0.code, "FORBIDDEN", "{}", cancel.0.message);
		assert_eq!(live_consumer(&ctx.root, "feed").await, None);
	});
}

#[test]
fn authenticating_again_as_the_same_identity_keeps_the_consumer() {
	// A token refresh must never cost a healthy consumer its stream; only a change of identity does.
	run(|ctx| async move {
		create_user(&ctx.root, "alice", "alice-token").await;
		allow_connect(&ctx.root, "feed").await;
		let mut alice = connect_as(ctx.port, WireFormat::Results, "alice-token").await;
		let mut consumer = alice.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		alice.authenticate("alice-token").await.unwrap();

		nothing_within(&mut consumer, QUIET).await;
		assert_eq!(live_consumer(&ctx.root, "feed").await.as_deref(), Some("d-1"));
		insert(&ctx.root, &[1]).await;
		assert_eq!(ids(&next(&mut consumer).await), [1]);
	});
}

#[test]
fn authenticating_as_another_identity_closes_the_consumer_with_dsubs_007() {
	// Admitted as alice, the consumer must never keep delivering once the socket speaks for bob.
	run(|ctx| async move {
		create_user(&ctx.root, "alice", "alice-token").await;
		create_user(&ctx.root, "bob", "bob-token").await;
		allow_connect(&ctx.root, "feed").await;
		let mut client = connect_as(ctx.port, WireFormat::Results, "alice-token").await;
		let mut consumer = client.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		client.authenticate("bob-token").await.unwrap();

		ended(&mut consumer).await;
		assert_eq!(close_code(&consumer), Some("DSUBS_007"));
		assert_eq!(live_consumer(&ctx.root, "feed").await, None);
	});
}

#[test]
fn logout_closes_the_consumer_with_dsubs_007() {
	// Only a session token can be revoked, so alice must log in with a password for the logout to work.
	run(|ctx| async move {
		ctx.root.admin("create user alice", None).await.unwrap();
		ctx.root.admin("create authentication method password with { ttl: forever }", None).await.unwrap();
		ctx.root.admin("create authentication for alice { method: password; password: 'alice-pass' }", None)
			.await
			.unwrap();
		allow_connect(&ctx.root, "feed").await;
		let mut client = WsClient::connect(&url(ctx.port), WireFormat::Results).await.unwrap();
		client.login_with_password("alice", "alice-pass").await.unwrap();
		let mut consumer = client.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		client.logout().await.unwrap();

		ended(&mut consumer).await;
		assert_eq!(close_code(&consumer), Some("DSUBS_007"));
		assert_eq!(live_consumer(&ctx.root, "feed").await, None);
	});
}
