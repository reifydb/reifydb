// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::future::Future;

use reifydb::{Database, WithSubsystem, server};
use reifydb_client::{
	DurableConsumeOptions, EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient,
	GrpcEphemeralSubscription, WireFormat, WsClient, WsEphemeralSubscription,
};
use reifydb_value::{params::Params, value::duration::Duration};
use tokio::{
	runtime::Runtime,
	time::{sleep, timeout},
};

const KEEPALIVE: Duration = Duration::from_milliseconds_const(200);
const TEN_KEEPALIVES: Duration = Duration::from_seconds_const(2);
const ARRIVES: Duration = Duration::from_seconds_const(20);

fn server_with_alice() -> Database {
	let server = server::memory()
		.with_fast_shutdown()
		.with_ws(|ws| ws.bind_addr("::1:0").keepalive_interval(KEEPALIVE))
		.with_grpc(|grpc| grpc.bind_addr("::1:0").keepalive_interval(KEEPALIVE))
		.with_flow(|flow| flow)
		.build()
		.unwrap();
	for rql in [
		"create authentication method token with { ttl: forever }",
		"create user alice",
		"create authentication for alice { method: token; token: 'alicetok' }",
		"create namespace app",
		"create table app::t { id: int32 }",
		"create table policy t_read on app::t { from: { filter { true } } }",
		"create durable subscription app::feed { id: int32 } as { from app::t }",
		"create durable subscription policy feed_connect on app::feed { connect: { filter { true } } }",
		"create session policy allow_ephemeral_subscribe { ephemeral_subscription: { filter { true } } }",
	] {
		server.admin_as_root(rql, Params::None).unwrap();
	}
	server
}

fn insert(server: &Database, id: i32) {
	server.command_as_root(&format!("insert app::t [{{ id: {id} }}]"), Params::None).unwrap();
}

fn revoke(server: &Database) {
	server.admin_as_root("drop authentication for alice { method: token }", Params::None).unwrap();
}

async fn ws_client(server: &Database) -> WsClient {
	let port = server.sub_server_ws().unwrap().port().unwrap();
	WsClient::connect(&format!("ws://[::1]:{port}"), WireFormat::Results).await.unwrap()
}

async fn grpc_client(server: &Database) -> GrpcClient {
	let port = server.sub_server_grpc().unwrap().port().unwrap();
	let mut client = GrpcClient::connect(&format!("http://[::1]:{port}"), WireFormat::Rbcf).await.unwrap();
	client.authenticate("alicetok");
	client
}

fn every_row() -> [EphemeralSubscribeItem<'static>; 1] {
	[EphemeralSubscribeItem::new("from app::t", EphemeralSubscriptionConfig::default())]
}

async fn arrives<T>(change: impl Future<Output = Option<T>>, within: Duration) -> bool {
	matches!(timeout(within.to_std(), change).await, Ok(Some(_)))
}

#[test]
fn an_open_websocket_answers_no_query_once_its_key_is_revoked() {
	// Without a key check after login, a revoked key keeps reading for as long as its connection stays open.
	let server = server_with_alice();
	insert(&server, 1);
	Runtime::new().unwrap().block_on(async {
		let mut open = ws_client(&server).await;
		open.authenticate("alicetok").await.unwrap();
		let before = open.query("from app::t", None).await.unwrap();
		assert_eq!(before[0].rows().count(), 1, "the key must read the row while it is valid");

		revoke(&server);

		let refused = ws_client(&server).await.authenticate("alicetok").await;
		assert!(refused.is_err(), "the revoked key must not log in again, or the check below proves nothing");
		let after = open.query("from app::t", None).await;
		assert!(after.is_err(), "the open connection still read {} row(s)", after.unwrap()[0].rows().count());
	});
}

#[test]
fn an_open_websocket_subscription_gets_no_row_once_its_key_is_revoked() {
	// A client that only listens sends no request, so a check made per request alone never reaches it.
	let server = server_with_alice();
	Runtime::new().unwrap().block_on(async {
		let mut client = ws_client(&server).await;
		client.authenticate("alicetok").await.unwrap();
		let mut open: WsEphemeralSubscription =
			client.ephemeral_subscribe(&every_row()).await.unwrap().remove(0);
		insert(&server, 1);
		assert!(arrives(open.ephemeral_recv(), ARRIVES).await, "the subscription must work before the revoke");

		revoke(&server);
		sleep(TEN_KEEPALIVES.to_std()).await;
		insert(&server, 2);

		assert!(
			!arrives(open.ephemeral_recv(), TEN_KEEPALIVES).await,
			"a row written after the revoke arrived"
		);
	});
}

#[test]
fn an_open_grpc_subscription_gets_no_row_once_its_key_is_revoked() {
	// The key is read once when the stream opens, so without a later check the stream outlives the key.
	let server = server_with_alice();
	Runtime::new().unwrap().block_on(async {
		let client = grpc_client(&server).await;
		let mut open: GrpcEphemeralSubscription =
			client.ephemeral_subscribe(&every_row()).await.unwrap().remove(0);
		insert(&server, 1);
		assert!(arrives(open.ephemeral_recv(), ARRIVES).await, "the subscription must work before the revoke");

		revoke(&server);
		assert!(client.query("from app::t", None).await.is_err(), "a new request must already refuse the key");
		sleep(TEN_KEEPALIVES.to_std()).await;
		insert(&server, 2);

		assert!(
			!arrives(open.ephemeral_recv(), TEN_KEEPALIVES).await,
			"a row written after the revoke arrived"
		);
	});
}

#[test]
fn an_open_websocket_durable_consumer_gets_no_record_once_its_key_is_revoked() {
	// A durable consumer keeps its own delivery path, so ending only the other subscriptions leaves it reading.
	let server = server_with_alice();
	Runtime::new().unwrap().block_on(async {
		let mut client = ws_client(&server).await;
		client.authenticate("alicetok").await.unwrap();
		let mut open =
			client.durable_consume("app::feed", "worker", DurableConsumeOptions::default()).await.unwrap();
		insert(&server, 1);
		let first = timeout(ARRIVES.to_std(), open.durable_recv()).await.unwrap().unwrap();
		first.iter().for_each(|record| first.mark_accept(record));
		let stale = client.durable_acknowledge(&first).await.unwrap();
		assert!(stale.is_empty(), "an unconfirmed batch holds back the next one, which hides the row below");

		revoke(&server);
		sleep(TEN_KEEPALIVES.to_std()).await;
		insert(&server, 2);

		assert!(!arrives(open.durable_recv(), TEN_KEEPALIVES).await, "a row written after the revoke arrived");
	});
}

#[test]
fn an_open_grpc_durable_consumer_gets_no_record_once_its_key_is_revoked() {
	// The durable stream has its own end conditions, so a check on the other stream alone leaves it open.
	let server = server_with_alice();
	Runtime::new().unwrap().block_on(async {
		let client = grpc_client(&server).await;
		let mut open =
			client.durable_consume("app::feed", "worker", DurableConsumeOptions::default()).await.unwrap();
		insert(&server, 1);
		let first = timeout(ARRIVES.to_std(), open.durable_recv()).await.unwrap().unwrap();
		first.iter().for_each(|record| first.mark_accept(record));
		let stale = client.durable_acknowledge(&first).await.unwrap();
		assert!(stale.is_empty(), "an unconfirmed batch holds back the next one, which hides the row below");

		revoke(&server);
		sleep(TEN_KEEPALIVES.to_std()).await;
		insert(&server, 2);

		assert!(!arrives(open.durable_recv(), TEN_KEEPALIVES).await, "a row written after the revoke arrived");
	});
}

#[test]
fn an_open_connection_with_a_valid_key_outlives_many_checks() {
	// A check that is wrong for a valid key would cut off every client after one keepalive.
	let server = server_with_alice();
	Runtime::new().unwrap().block_on(async {
		let mut ws = ws_client(&server).await;
		ws.authenticate("alicetok").await.unwrap();
		let mut ws_open = ws.ephemeral_subscribe(&every_row()).await.unwrap().remove(0);
		let grpc = grpc_client(&server).await;
		let mut grpc_open = grpc.ephemeral_subscribe(&every_row()).await.unwrap().remove(0);

		sleep(TEN_KEEPALIVES.to_std()).await;
		insert(&server, 1);

		assert!(arrives(ws_open.ephemeral_recv(), ARRIVES).await, "the websocket subscription must live on");
		assert!(arrives(grpc_open.ephemeral_recv(), ARRIVES).await, "the grpc subscription must live on");
		assert!(ws.query("from app::t", None).await.is_ok(), "the websocket must still answer queries");
	});
}
