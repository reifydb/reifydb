// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use futures_util::{SinkExt, StreamExt};
use reifydb::{Database, WithSubsystem, server};
use reifydb_value::{params::Params, value::duration::Duration};
use serde_json::{Value, from_str};
use tokio::{
	net::TcpStream,
	runtime::Runtime,
	time::{Instant, sleep, timeout},
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

const AUTH: &str = r#"{"id":"1","type":"Auth","payload":{"token":"t"}}"#;

type Ws = WebSocketStream<TcpStream>;

fn database() -> Database {
	let db = server::memory()
		.with_ws(|ws| {
			ws.bind_addr("127.0.0.1:0")
				.keepalive_interval(Duration::from_milliseconds(200).expect("200 ms"))
				.keepalive_timeout(Duration::from_milliseconds(300).expect("300 ms"))
		})
		.build()
		.expect("database with ws builds");
	db.admin_as_root("CREATE AUTHENTICATION METHOD token WITH { ttl: forever }", Params::None)
		.expect("declare token method");
	db.admin_as_root("CREATE AUTHENTICATION FOR root { method: token; token: 't' }", Params::None)
		.expect("create root token");
	db
}

async fn connect(port: u16) -> Ws {
	let tcp = TcpStream::connect(("127.0.0.1", port)).await.expect("tcp connect");
	let (ws, _) = client_async(format!("ws://127.0.0.1:{port}/"), tcp).await.expect("upgrade over tcp");
	ws
}

async fn closed_within(ws: &mut Ws, limit: Duration) -> bool {
	let end = Instant::now() + limit.to_std();
	loop {
		match timeout(end.saturating_duration_since(Instant::now()), ws.next()).await {
			Err(_) => return false,
			Ok(None) | Ok(Some(Err(_))) | Ok(Some(Ok(Message::Close(_)))) => return true,
			Ok(Some(Ok(_))) => continue,
		}
	}
}

async fn auth_answer(ws: &mut Ws) -> Value {
	ws.send(Message::Text(AUTH.into())).await.expect("send auth");
	loop {
		let message = timeout(Duration::from_seconds(10).expect("ten seconds").to_std(), ws.next())
			.await
			.expect("a message within 10 s")
			.expect("stream still open")
			.expect("a websocket frame");
		if let Message::Text(text) = message {
			return from_str(&text).expect("a json message");
		}
	}
}

#[test]
fn a_silent_client_receives_a_ping_within_the_interval() {
	// Without a server ping an idle socket carries no frames, and proxies cut it as idle.
	let db = database();
	let port = db.sub_server_ws().expect("ws subsystem").port().expect("bound port");
	let runtime = Runtime::new().expect("test runtime");
	runtime.block_on(async {
		let mut ws = connect(port).await;
		let frame = timeout(Duration::from_seconds(1).expect("one second").to_std(), ws.next())
			.await
			.expect("a frame within 1 s on an idle socket")
			.expect("stream still open")
			.expect("a websocket frame");
		assert!(matches!(frame, Message::Ping(_)), "expected a keepalive ping, got {frame:?}");
	});
}

#[test]
fn a_client_that_never_answers_is_closed_after_interval_plus_timeout() {
	// A peer silent past interval + timeout (500 ms) is dead and must free its slot, so the server closes it.
	let db = database();
	let port = db.sub_server_ws().expect("ws subsystem").port().expect("bound port");
	let runtime = Runtime::new().expect("test runtime");
	runtime.block_on(async {
		let mut ws = connect(port).await;
		sleep(Duration::from_seconds(1).expect("one second").to_std()).await;
		assert!(
			closed_within(&mut ws, Duration::from_seconds(2).expect("two seconds")).await,
			"a peer that never answered must be closed by the server"
		);
	});
}

#[test]
fn a_client_that_answers_pings_stays_open_past_the_deadline() {
	// Pongs must reset the deadline, otherwise every live client is cut every 500 ms.
	let db = database();
	let port = db.sub_server_ws().expect("ws subsystem").port().expect("bound port");
	let runtime = Runtime::new().expect("test runtime");
	runtime.block_on(async {
		let mut ws = connect(port).await;
		assert!(
			!closed_within(&mut ws, Duration::from_milliseconds(1500).expect("1500 ms")).await,
			"a client answering pings was closed"
		);
		let auth = auth_answer(&mut ws).await;
		assert_eq!(auth["type"], "Auth", "{auth}");
	});
}
