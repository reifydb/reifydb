// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use futures_util::{SinkExt, StreamExt};
use reifydb_value::{params::Params, value::duration::Duration};
use serde_json::{Value as JsonValue, from_str, json};
use tokio::{runtime::Runtime, time::timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tonic::{Request, client::Grpc, codegen::http::uri::PathAndQuery, transport::Endpoint};
use tonic_prost::ProstCodec;

use crate::hydrate::database;

const QUIET: i64 = 700;

#[derive(Clone, PartialEq, ::prost::Message)]
struct OldHydration {
	#[prost(bool, optional, tag = "1")]
	enabled: Option<bool>,
	#[prost(uint64, optional, tag = "2")]
	rows_max: Option<u64>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct OldOptions {
	#[prost(message, optional, tag = "1")]
	hydration: Option<OldHydration>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct OldItem {
	#[prost(string, tag = "1")]
	rql: String,
	#[prost(message, optional, tag = "2")]
	options: Option<OldOptions>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct OldRequest {
	#[prost(message, repeated, tag = "1")]
	items: Vec<OldItem>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct Event {
	#[prost(bytes = "vec", optional, tag = "1")]
	subscribed: Option<Vec<u8>>,
	#[prost(bytes = "vec", optional, tag = "2")]
	change: Option<Vec<u8>>,
	#[prost(bytes = "vec", optional, tag = "3")]
	closed: Option<Vec<u8>>,
}

#[test]
fn ws_ignores_the_old_option() {
	// The old option must neither fail the call nor load rows, it is an unknown name now.
	let db = database();
	db.command_as_root("INSERT app::t [{ id: 1, n: 0 }]", Params::None).unwrap();
	let port = db.sub_server_ws().unwrap().admin_port().unwrap();
	Runtime::new().unwrap().block_on(async {
		let (mut socket, _) = connect_async(format!("ws://[::1]:{port}")).await.unwrap();
		let auth = json!({ "id": "a", "type": "Auth", "payload": { "token": "secret" } });
		socket.send(Message::text(auth.to_string())).await.unwrap();
		let subscribe = json!({ "id": "s", "type": "EphemeralSubscriptionSubscribe", "payload": {
			"format": "json",
			"ephemeral_subscriptions": [{
				"rql": "from app::t",
				"options": { "hydration": { "enabled": true, "max_rows": 10 } }
			}]
		}});
		socket.send(Message::text(subscribe.to_string())).await.unwrap();
		let mut kinds: Vec<String> = Vec::new();
		let wait = Duration::from_milliseconds(QUIET).unwrap().to_std();
		while let Ok(Some(message)) = timeout(wait, socket.next()).await {
			if let Message::Text(text) = message.unwrap() {
				let value: JsonValue = from_str(&text).unwrap();
				kinds.push(value["type"].as_str().unwrap().to_string());
			}
		}
		assert_eq!(kinds, vec!["Auth", "EphemeralSubscriptionSubscribed"]);
	});
}

#[test]
fn grpc_ignores_the_old_option() {
	// Field 1 is reserved, so an old client must get the same answer as over ws.
	let db = database();
	db.command_as_root("INSERT app::t [{ id: 1, n: 0 }]", Params::None).unwrap();
	let port = db.sub_server_grpc().unwrap().admin_port().unwrap();
	Runtime::new().unwrap().block_on(async {
		let channel = Endpoint::from_shared(format!("http://[::1]:{port}")).unwrap().connect().await.unwrap();
		let mut client = Grpc::new(channel);
		client.ready().await.unwrap();
		let mut request = Request::new(OldRequest {
			items: vec![OldItem {
				rql: "from app::t".to_string(),
				options: Some(OldOptions {
					hydration: Some(OldHydration {
						enabled: Some(true),
						rows_max: Some(10),
					}),
				}),
			}],
		});
		request.metadata_mut().insert("authorization", "Bearer secret".parse().unwrap());
		let codec: ProstCodec<OldRequest, Event> = ProstCodec::default();
		let path = PathAndQuery::from_static("/reifydb.v1.ReifyDB/EphemeralSubscriptionSubscribe");
		let mut events = client.server_streaming(request, path, codec).await.unwrap().into_inner();
		let mut subscribed = 0;
		let wait = Duration::from_milliseconds(QUIET).unwrap().to_std();
		while let Ok(Some(event)) = timeout(wait, events.message()).await.map(|event| event.unwrap()) {
			assert_eq!(event.change, None, "no rows may arrive at the start");
			assert_eq!(event.closed, None, "the subscription must stay open");
			subscribed += usize::from(event.subscribed.is_some());
		}
		assert_eq!(subscribed, 1);
	});
}
