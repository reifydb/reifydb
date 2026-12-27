// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{future::Future, sync::Arc};

use reifydb_client::{
	EphemeralSubscribeItem, EphemeralSubscriptionConfig, ReconnectOptions, WireFormat, WsClient, WsClientOptions,
	WsEphemeralSubscription, reconnect_attempts::ReconnectAttempts,
};
use reifydb_value::value::{duration::Duration, ephemeral_subscription::hydrate_rows::HydrateRows};
use tokio::{runtime::Runtime, time::timeout};

use super::{create_test_table, recv_with_timeout, unique_table_name};
use crate::{
	common::{cleanup_server, create_server_instance, start_server_and_get_ws_port},
	proxy::TcpProxy,
};

fn with_ephemeral_subscription<F, Fut>(attempts: u32, test: F)
where
	F: FnOnce(TcpProxy, WsClient, String, WsEphemeralSubscription) -> Fut,
	Fut: Future<Output = ()>,
{
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();
	runtime.block_on(async {
		let proxy = TcpProxy::start(port).await;
		let options = WsClientOptions {
			format: WireFormat::Rbcf,
			reconnect: ReconnectOptions {
				reconnect_delay_ms: 20,
				reconnect_attempts_max: ReconnectAttempts::new(attempts),
				..Default::default()
			},
		};
		let mut client = WsClient::connect_with_options(&proxy.ws_url(), options).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();
		let table = unique_table_name("close_reason");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();
		let sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig {
					hydrate: Some(HydrateRows::new(100)),
					..Default::default()
				},
			)])
			.await
			.unwrap()
			.remove(0);
		test(proxy, client, table, sub).await;
	});
	cleanup_server(Some(server));
}

async fn ended(sub: &mut WsEphemeralSubscription) {
	let patience = Duration::from_seconds(10).unwrap().to_std();
	let last = timeout(patience, sub.ephemeral_recv()).await.expect("the handle must end");
	assert!(last.is_none(), "the handle must end without another change");
}

fn close_code(sub: &WsEphemeralSubscription) -> Option<&str> {
	sub.ephemeral_close_reason().map(|reason| reason.code.as_str())
}

#[test]
fn a_connection_lost_for_good_is_the_close_reason() {
	// An empty reason here would look the same as the caller's own unsubscribe.
	with_ephemeral_subscription(2, |proxy, client, _table, mut sub| async move {
		proxy.pause();
		proxy.kill();

		ended(&mut sub).await;

		assert_eq!(close_code(&sub), Some("CONNECTION_LOST"));
		drop(client);
	});
}

#[test]
fn an_unsubscribe_leaves_no_close_reason() {
	// Only an end the caller did not ask for may carry a reason, otherwise every clean stop looks like a fault.
	with_ephemeral_subscription(2, |_proxy, client, _table, mut sub| async move {
		let id = sub.ephemeral_subscription_id().to_string();
		client.ephemeral_unsubscribe(&[&id]).await.unwrap();

		ended(&mut sub).await;

		assert_eq!(close_code(&sub), None);
	});
}

#[test]
fn a_connection_that_comes_back_leaves_no_close_reason() {
	// A reason set on every drop would mark a subscription as closed while it still delivers rows.
	with_ephemeral_subscription(20, |proxy, client, table, mut sub| async move {
		client.command(&format!("INSERT test::{} [{{ id: 1 }}]", table), None).await.unwrap();
		recv_with_timeout(&mut sub, 5000).await.expect("initial change");

		proxy.kill();

		recv_with_timeout(&mut sub, 5000).await.expect("the replayed row after the reconnect");
		assert_eq!(close_code(&sub), None);
	});
}
