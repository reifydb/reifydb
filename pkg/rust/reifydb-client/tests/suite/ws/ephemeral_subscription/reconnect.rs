// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! A `TcpProxy` sits between the client and the server so a disconnect can be injected while the
//! client keeps dialing the same URL - restarting the server would move its ephemeral port and
//! defeat reconnection instead of testing it.

use std::{future::Future, sync::Arc};

use futures_util::{SinkExt, StreamExt};
use reifydb_client::{
	ChangeKind, EphemeralSubscribeItem, EphemeralSubscriptionConfig, ReconnectOptions, WireFormat, WsClientOptions,
	reconnect_attempts::ReconnectAttempts,
};
use reifydb_value::value::duration::Duration;
use serde_json::{Value, from_str, json};
use tokio::{
	join,
	net::{TcpListener, TcpStream},
	runtime::Runtime,
	sync::mpsc,
	time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use super::{create_test_table, find_column, recv_with_timeout, unique_table_name};
use crate::{
	common::{cleanup_server, create_server_instance, start_server_and_get_ws_port},
	proxy::TcpProxy,
};

fn with_ws_server<F, Fut>(test: F)
where
	F: FnOnce(u16) -> Fut,
	Fut: Future<Output = ()>,
{
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();
	runtime.block_on(test(port));
	cleanup_server(Some(server));
}

/// Hydration disabled so a resubscribe never replays prior rows - only genuinely new inserts
/// produce changes, keeping the post-reconnect assertions unambiguous.
fn no_hydration() -> EphemeralSubscriptionConfig {
	EphemeralSubscriptionConfig {
		hydrate: None,
		rows_max: None,
		throttle: None,
		linger: None,
	}
}

fn options(reconnect: ReconnectOptions) -> WsClientOptions {
	WsClientOptions {
		format: WireFormat::Results,
		reconnect,
	}
}

fn signal_hook(tx: mpsc::UnboundedSender<()>) -> Arc<dyn Fn() + Send + Sync> {
	Arc::new(move || {
		let _ = tx.send(());
	})
}

async fn fired_within(rx: &mut mpsc::UnboundedReceiver<()>, timeout_ms: u64) -> bool {
	let dur = Duration::from_milliseconds(timeout_ms as i64).unwrap().to_std();
	matches!(timeout(dur, rx.recv()).await, Ok(Some(())))
}

#[test]
fn reconnect_transparently_ephemeral_resubscribes_standalone() {
	with_ws_server(|port| async move {
		let proxy = TcpProxy::start(port).await;
		let (recon_tx, mut recon_rx) = mpsc::unbounded_channel();
		let reconnect = ReconnectOptions {
			reconnect_delay_ms: 20,
			reconnect_attempts_max: ReconnectAttempts::new(20),
			on_reconnect: Some(signal_hook(recon_tx)),
			..Default::default()
		};

		let mut client = reifydb_client::WsClient::connect_with_options(&proxy.ws_url(), options(reconnect))
			.await
			.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let table = unique_table_name("reconn_std");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();
		let rql = format!("from test::{}", table);
		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(&rql, no_hydration())])
			.await
			.unwrap()
			.remove(0);

		client.command(&format!("INSERT test::{} [{{ id: 1 }}]", table), None).await.unwrap();
		let first = recv_with_timeout(&mut sub, 5000).await.expect("initial change");
		assert_eq!(first.ephemeral_subscription_id, sub.ephemeral_subscription_id());

		proxy.kill();
		assert!(fired_within(&mut recon_rx, 5000).await, "client should reconnect after the socket drops");

		client.command(&format!("INSERT test::{} [{{ id: 2 }}]", table), None).await.unwrap();
		let second = recv_with_timeout(&mut sub, 5000).await.expect("change after reconnect");
		assert_eq!(
			second.ephemeral_subscription_id,
			sub.ephemeral_subscription_id(),
			"the stable subscription id survives the reconnect"
		);
		assert_eq!(second.changes[0].kind, ChangeKind::Insert);

		client.close().await.unwrap();
	});
}

#[test]
fn reconnect_ephemeral_resubscribes_every_item_of_one_call() {
	with_ws_server(|port| async move {
		let proxy = TcpProxy::start(port).await;
		let (recon_tx, mut recon_rx) = mpsc::unbounded_channel();
		let reconnect = ReconnectOptions {
			reconnect_delay_ms: 20,
			reconnect_attempts_max: ReconnectAttempts::new(20),
			on_reconnect: Some(signal_hook(recon_tx)),
			..Default::default()
		};

		let mut client = reifydb_client::WsClient::connect_with_options(&proxy.ws_url(), options(reconnect))
			.await
			.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let tables = [unique_table_name("reconn_call_a"), unique_table_name("reconn_call_b")];
		for table in &tables {
			create_test_table(&client, table, &[("id", "int32")]).await.unwrap();
		}
		let queries: Vec<String> = tables.iter().map(|table| format!("from test::{}", table)).collect();
		let items: Vec<EphemeralSubscribeItem> =
			queries.iter().map(|query| EphemeralSubscribeItem::new(query, no_hydration())).collect();
		let mut subs = client.ephemeral_subscribe(&items).await.unwrap();
		let sub_ids: Vec<String> = subs.iter().map(|sub| sub.ephemeral_subscription_id().to_string()).collect();

		for (k, table) in tables.iter().enumerate() {
			client.command(&format!("INSERT test::{} [{{ id: {} }}]", table, k * 10), None).await.unwrap();
		}
		for (k, sub) in subs.iter_mut().enumerate() {
			let first = recv_with_timeout(sub, 5000).await.expect("initial change");
			assert_eq!(first.ephemeral_subscription_id, sub_ids[k]);
			assert_eq!(find_column(&first.body, "id").unwrap().payload[0], (k * 10).to_string());
		}

		proxy.kill();
		assert!(fired_within(&mut recon_rx, 5000).await, "client should reconnect after the socket drops");

		for (k, table) in tables.iter().enumerate() {
			client.command(&format!("INSERT test::{} [{{ id: {} }}]", table, k * 10 + 1), None)
				.await
				.unwrap();
		}
		for (k, sub) in subs.iter_mut().enumerate() {
			let second = recv_with_timeout(sub, 5000).await.expect("change after reconnect");
			assert_eq!(
				second.ephemeral_subscription_id, sub_ids[k],
				"the stable subscription id survives the reconnect"
			);
			assert_eq!(
				sub.ephemeral_subscription_id(),
				sub_ids[k],
				"the handle keeps its id across the reconnect"
			);
			assert_eq!(
				find_column(&second.body, "id").unwrap().payload[0],
				(k * 10 + 1).to_string(),
				"each handle keeps streaming its own table after the reconnect"
			);
		}

		client.close().await.unwrap();
	});
}

async fn accept(listener: &TcpListener) -> WebSocketStream<TcpStream> {
	accept_async(listener.accept().await.unwrap().0).await.unwrap()
}

async fn subscribe_request_id(server: &mut WebSocketStream<TcpStream>) -> String {
	let Some(Ok(Message::Text(text))) = server.next().await else {
		panic!("the client must send a subscribe request");
	};
	let request = from_str::<Value>(&text).unwrap();
	assert_eq!(request["type"], "EphemeralSubscriptionSubscribe");
	request["id"].as_str().unwrap().to_string()
}

async fn confirm(server: &mut WebSocketStream<TcpStream>, id: &str) {
	let answer = json!({
		"id": id,
		"type": "EphemeralSubscriptionSubscribed",
		"payload": { "ephemeral_subscriptions": [{ "index": 0, "ephemeral_subscription_id": id }] },
	});
	server.send(Message::text(answer.to_string())).await.unwrap();
}

#[tokio::test]
async fn on_reconnect_waits_until_the_server_confirmed_every_subscription() {
	// Firing before the last confirmation, a row written from the callback would never reach that subscription.
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let url = format!("ws://{}", listener.local_addr().unwrap());
	let (recon_tx, mut recon_rx) = mpsc::unbounded_channel();
	let reconnect = ReconnectOptions {
		reconnect_delay_ms: 20,
		reconnect_attempts_max: ReconnectAttempts::new(20),
		on_reconnect: Some(signal_hook(recon_tx)),
		..Default::default()
	};
	let (client, mut server) =
		join!(reifydb_client::WsClient::connect_with_options(&url, options(reconnect)), accept(&listener));
	let client = client.unwrap();
	let mut subs = Vec::new();
	for rql in ["from test::a", "from test::b"] {
		let items = [EphemeralSubscribeItem::new(rql, no_hydration())];
		let (sub, ()) = join!(client.ephemeral_subscribe(&items), async {
			let id = subscribe_request_id(&mut server).await;
			confirm(&mut server, &id).await;
		});
		subs.push(sub.unwrap());
	}

	drop(server);
	let mut server = accept(&listener).await;
	let first = subscribe_request_id(&mut server).await;
	let second = subscribe_request_id(&mut server).await;
	assert!(!fired_within(&mut recon_rx, 200).await, "no subscription is confirmed yet");
	confirm(&mut server, &first).await;
	assert!(!fired_within(&mut recon_rx, 200).await, "the second subscription is not confirmed yet");
	confirm(&mut server, &second).await;
	assert!(fired_within(&mut recon_rx, 5000).await, "every subscription is confirmed");
	assert!(!fired_within(&mut recon_rx, 200).await, "one reconnect is announced once");
}

#[test]
fn pending_request_rejected_with_connection_lost() {
	with_ws_server(|port| async move {
		let proxy = TcpProxy::start(port).await;
		let reconnect = ReconnectOptions {
			reconnect_delay_ms: 50,
			reconnect_attempts_max: ReconnectAttempts::new(5),
			..Default::default()
		};

		let mut client = reifydb_client::WsClient::connect_with_options(&proxy.ws_url(), options(reconnect))
			.await
			.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let table = unique_table_name("reconn_reject");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();

		// Pause so reconnection cannot immediately succeed, then drop the live connection.
		proxy.pause();
		proxy.kill();

		let result = client.command(&format!("INSERT test::{} [{{ id: 1 }}]", table), None).await;
		let err = result.expect_err("a request issued across a dropped connection must fail");
		assert_eq!(err.0.code, "CONNECTION_LOST");

		client.close().await.unwrap();
	});
}

#[test]
fn backoff_is_exponential_then_attempts_are_exhausted() {
	with_ws_server(|port| async move {
		let proxy = TcpProxy::start(port).await;
		let (recon_tx, mut recon_rx) = mpsc::unbounded_channel();
		let (discon_tx, mut discon_rx) = mpsc::unbounded_channel();
		let reconnect = ReconnectOptions {
			reconnect_delay_ms: 20,
			reconnect_attempts_max: ReconnectAttempts::new(3),
			on_reconnect: Some(signal_hook(recon_tx)),
			on_disconnect: Some(signal_hook(discon_tx)),
			..Default::default()
		};

		let mut client = reifydb_client::WsClient::connect_with_options(&proxy.ws_url(), options(reconnect))
			.await
			.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let table = unique_table_name("reconn_exhaust");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();
		let rql = format!("from test::{}", table);
		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(&rql, no_hydration())])
			.await
			.unwrap()
			.remove(0);

		// Refuse every reconnect so the client exhausts its attempts.
		proxy.pause();
		let start = tokio::time::Instant::now();
		proxy.kill();

		assert!(fired_within(&mut discon_rx, 5000).await, "on_disconnect fires when the socket drops");

		// Once attempts are exhausted the connection task ends and recv() reports end-of-stream.
		let ended = sub.ephemeral_recv().await;
		let elapsed = start.elapsed();
		assert!(ended.is_none(), "recv() ends after reconnection is abandoned");

		// Three attempts back off 20 + 40 + 80 ms; linear retries would total only ~60ms.
		let expected = Duration::from_milliseconds(120).unwrap().to_std();
		assert!(elapsed >= expected, "expected exponential backoff (>=120ms), took {:?}", elapsed);
		assert!(!fired_within(&mut recon_rx, 200).await, "on_reconnect must not fire while paused");

		client.close().await.unwrap();
	});
}

#[test]
fn explicit_disconnect_disables_reconnect() {
	with_ws_server(|port| async move {
		let proxy = TcpProxy::start(port).await;
		let (recon_tx, mut recon_rx) = mpsc::unbounded_channel();
		let reconnect = ReconnectOptions {
			reconnect_delay_ms: 20,
			reconnect_attempts_max: ReconnectAttempts::new(5),
			on_reconnect: Some(signal_hook(recon_tx)),
			..Default::default()
		};

		let mut client = reifydb_client::WsClient::connect_with_options(&proxy.ws_url(), options(reconnect))
			.await
			.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let table = unique_table_name("reconn_disc");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();
		let rql = format!("from test::{}", table);
		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(&rql, no_hydration())])
			.await
			.unwrap()
			.remove(0);

		client.disconnect().await;

		let ended = sub.ephemeral_recv().await;
		assert!(ended.is_none(), "recv() ends after an explicit disconnect");
		assert!(
			!fired_within(&mut recon_rx, 200).await,
			"an explicitly disconnected client must not reconnect"
		);
	});
}
