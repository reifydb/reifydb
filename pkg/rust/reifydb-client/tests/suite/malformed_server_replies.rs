// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	convert::Infallible,
	future::{Ready, ready},
	sync::Arc,
	task::{Context, Poll},
};

use futures_util::{SinkExt, StreamExt};
use reifydb_client::{
	EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient, HttpClient, WireFormat, ws::WsClient,
};
use reifydb_codec::result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions, rows::Rows};
use reifydb_testing_core::rows::{layout_of, rows_of};
use reifydb_value::{
	error::Diagnostic,
	fragment::{Fragment, sources::WithSources},
	value::{
		Value as RowValue,
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use rustls::crypto::ring::default_provider;
use serde_json::{Value, from_str, json, to_string};
use tokio::{net::TcpListener, spawn, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tonic::{
	Code, Status,
	body::Body,
	codegen::{
		Service,
		http::{Request as GrpcRequest, Response as GrpcResponse},
	},
	server::NamedService,
	transport::{Server, server::TcpIncoming},
};

const WAIT: Duration = Duration::from_seconds_const(5);

async fn ws_server_sending(replies: impl FnOnce(&str) -> Vec<Message> + Send + 'static) -> String {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	spawn(async move {
		let (stream, _) = listener.accept().await.unwrap();
		let mut socket = accept_async(stream).await.unwrap();
		let request = loop {
			match socket.next().await {
				Some(Ok(Message::Text(text))) => break from_str::<Value>(&text).unwrap(),
				Some(Ok(_)) => continue,
				_ => return,
			}
		};
		for reply in replies(request["id"].as_str().unwrap()) {
			socket.send(reply).await.unwrap();
		}
		while socket.next().await.is_some() {}
	});
	format!("ws://{address}")
}

async fn ws_server_replying(reply: impl FnOnce(&str) -> Message + Send + 'static) -> String {
	ws_server_sending(|id| vec![reply(id)]).await
}

fn one_row_rbcf() -> Vec<u8> {
	let result_set = int32_result_set();
	encode_result_sets(&[result_set], &EncodeOptions::default()).unwrap()
}

fn query_envelope(id: &str, meta: &str) -> Vec<u8> {
	let mut envelope = vec![0u8];
	envelope.extend_from_slice(&(id.len() as u32).to_le_bytes());
	envelope.extend_from_slice(id.as_bytes());
	envelope.extend_from_slice(&(meta.len() as u32).to_le_bytes());
	envelope.extend_from_slice(meta.as_bytes());
	envelope.extend_from_slice(&one_row_rbcf());
	envelope
}

fn binary_query_reply(id: &str, meta: &str) -> Message {
	Message::binary(query_envelope(id, meta))
}

fn change_envelope(ephemeral_subscription_id: &str, rbcf: &[u8]) -> Vec<u8> {
	let mut envelope = vec![1u8];
	envelope.extend_from_slice(&1u32.to_le_bytes());
	envelope.extend_from_slice(&(ephemeral_subscription_id.len() as u32).to_le_bytes());
	envelope.extend_from_slice(ephemeral_subscription_id.as_bytes());
	envelope.extend_from_slice(&(rbcf.len() as u32).to_le_bytes());
	envelope.extend_from_slice(rbcf);
	envelope
}

#[tokio::test]
async fn a_ws_text_reply_the_client_cannot_parse_fails_the_request_instead_of_hanging() {
	// A reply that parses as neither a response nor a push must fail the request, or the caller waits forever.
	let url = ws_server_replying(|id| {
		Message::text(json!({ "id": id, "type": "Query", "payload": "not a query response" }).to_string())
	})
	.await;
	let client = WsClient::connect(&url, WireFormat::Results).await.unwrap();

	let result = timeout(WAIT.to_std(), client.query("from test::t", None)).await;

	assert!(matches!(result, Ok(Err(_))), "expected the request to fail, got {result:?}");
}

#[tokio::test]
async fn a_ws_binary_reply_with_malformed_meta_fails_the_request_instead_of_dropping_the_meta() {
	// Meta that fails to parse must fail the reply, or a broken reply looks like one that carried no meta.
	let url = ws_server_replying(|id| binary_query_reply(id, "not json")).await;
	let client = WsClient::connect(&url, WireFormat::Rbcf).await.unwrap();

	let result = timeout(WAIT.to_std(), client.query_with_meta("from test::t", None))
		.await
		.map(|reply| reply.map(|r| r.meta));

	assert!(matches!(result, Ok(Err(_))), "expected the request to fail, got {result:?}");
}

#[tokio::test]
async fn a_ws_binary_reply_to_a_json_only_request_fails_the_request_instead_of_panicking() {
	// A server that answers an auth request in binary must fail that request, not panic the caller.
	let url = ws_server_replying(|id| binary_query_reply(id, "")).await;
	let mut client = WsClient::connect(&url, WireFormat::Results).await.unwrap();

	let result =
		spawn(
			async move { timeout(WAIT.to_std(), client.authenticate("token")).await.map(|auth| auth.is_err()) },
		)
		.await;

	assert!(matches!(result, Ok(Ok(true))), "expected the request to fail, got {result:?}");
}

#[tokio::test]
async fn a_ws_binary_reply_cut_short_inside_its_meta_fails_the_request_instead_of_hanging() {
	// The request id is intact, so a reply truncated after it must fail that request or the caller waits forever.
	let meta = r#"{"fingerprint":"0123456789abcdef","duration":"1ms"}"#;
	let url = ws_server_replying(move |id| {
		let mut envelope = query_envelope(id, meta);
		envelope.truncate(1 + 4 + id.len() + 4 + meta.len() / 2);
		Message::binary(envelope)
	})
	.await;
	let client = WsClient::connect(&url, WireFormat::Rbcf).await.unwrap();

	let result = timeout(WAIT.to_std(), client.query("from test::t", None)).await;

	assert!(matches!(result, Ok(Err(_))), "expected the request to fail, got {result:?}");
}

fn ephemeral_subscribed(id: &str, server_ids: &[&str]) -> Message {
	let ephemeral_subscriptions: Vec<Value> = server_ids
		.iter()
		.enumerate()
		.map(|(index, server_id)| json!({ "index": index, "ephemeral_subscription_id": server_id }))
		.collect();
	Message::text(
		json!({ "id": id, "type": "EphemeralSubscriptionSubscribed", "payload": { "ephemeral_subscriptions": ephemeral_subscriptions } }).to_string(),
	)
}

fn items() -> Vec<EphemeralSubscribeItem<'static>> {
	vec![
		EphemeralSubscribeItem::new("from test::a", EphemeralSubscriptionConfig::default()),
		EphemeralSubscribeItem::new("from test::b", EphemeralSubscriptionConfig::default()),
	]
}

#[tokio::test]
async fn a_ws_change_cut_short_inside_an_entry_reaches_the_subscriber_as_a_decode_error() {
	// The subscription id is intact, so a truncated entry must surface as a decode error, not vanish.
	let url = ws_server_sending(|id| {
		let mut envelope = change_envelope("s1", &one_row_rbcf());
		envelope.truncate(envelope.len() - 8);
		vec![ephemeral_subscribed(id, &["s1"]), Message::binary(envelope)]
	})
	.await;
	let client = WsClient::connect(&url, WireFormat::Rbcf).await.unwrap();
	let item = EphemeralSubscribeItem::new("from test::t", EphemeralSubscriptionConfig::default());
	let mut handles = client.ephemeral_subscribe(&[item]).await.unwrap();

	let event = timeout(WAIT.to_std(), handles[0].ephemeral_recv()).await;

	assert!(
		matches!(&event, Ok(Some(change)) if change.decode_error.is_some()),
		"expected a decode error for the truncated entry, got {event:?}"
	);
}

#[tokio::test]
async fn a_closed_ephemeral_subscription_ends_only_its_own_handle() {
	// Closing every handle on one close, or ignoring the close, leaves a caller waiting forever or blind.
	let url = ws_server_sending(|id| {
		let change = json!({ "type": "EphemeralSubscriptionChange", "payload": { "entries": [
			{ "ephemeral_subscription_id": "s2", "content_type": "application/vnd.reifydb.results", "body": { "results": [] } }
		] } });
		vec![
			ephemeral_subscribed(id, &["s1", "s2"]),
			Message::text(
				json!({ "type": "EphemeralSubscriptionClosed", "payload": { "ephemeral_subscription_id": "s1" } })
					.to_string(),
			),
			Message::text(change.to_string()),
		]
	})
	.await;
	let client = WsClient::connect(&url, WireFormat::Results).await.unwrap();
	let mut handles = client.ephemeral_subscribe(&items()).await.unwrap();

	let first = timeout(WAIT.to_std(), handles[0].ephemeral_recv()).await;
	let second = timeout(WAIT.to_std(), handles[1].ephemeral_recv()).await;

	assert!(matches!(first, Ok(None)), "the closed handle must end, got {first:?}");
	assert!(matches!(second, Ok(Some(_))), "its sibling must keep receiving, got {second:?}");
}

#[tokio::test]
async fn an_ephemeral_subscribed_ack_missing_an_item_fails_the_call() {
	// Accepting a short ack hands the caller a handle no server subscription stands behind.
	let url = ws_server_sending(|id| vec![ephemeral_subscribed(id, &["s1"])]).await;
	let client = WsClient::connect(&url, WireFormat::Results).await.unwrap();

	let result = timeout(WAIT.to_std(), client.ephemeral_subscribe(&items())).await;

	assert!(matches!(result, Ok(Err(_))), "a short ack must fail the call");
}

#[tokio::test]
async fn an_http_request_to_a_closed_port_is_an_error_not_a_panic() {
	// A transport failure is the caller's to handle, so it must come back as an error, not abort the task.
	let _ = default_provider().install_default();
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	drop(listener);
	let client = HttpClient::connect(&format!("http://{address}"), WireFormat::Results).await.unwrap();

	let result =
		spawn(async move { client.query("from test::t", None).await.map(|result_sets| result_sets.len()) })
			.await;

	assert!(matches!(result, Ok(Err(_))), "expected the request to fail, got {result:?}");
}

fn int32_result_set() -> ResultSet {
	let layout = layout_of(&[("a", TypeSpec::bare(ValueType::Int32))]);
	let rows = rows_of(&layout, vec![vec![("a", RowValue::Int32(7))]]);
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

#[derive(Clone)]
struct StatusOnlyGrpcServer {
	code: Code,
	message: String,
}

impl NamedService for StatusOnlyGrpcServer {
	const NAME: &'static str = "reifydb.v1.ReifyDB";
}

impl Service<GrpcRequest<Body>> for StatusOnlyGrpcServer {
	type Response = GrpcResponse<Body>;
	type Error = Infallible;
	type Future = Ready<Result<Self::Response, Infallible>>;

	fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
		Poll::Ready(Ok(()))
	}

	fn call(&mut self, _: GrpcRequest<Body>) -> Self::Future {
		ready(Ok(Status::new(self.code, self.message.clone()).into_http()))
	}
}

async fn grpc_server_failing_with(code: Code, message: String) -> String {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let service = StatusOnlyGrpcServer {
		code,
		message,
	};
	spawn(async move {
		Server::builder().add_service(service).serve_with_incoming(TcpIncoming::from(listener)).await.unwrap();
	});
	format!("http://{address}")
}

async fn grpc_admin_error(code: Code, message: String) -> Diagnostic {
	let url = grpc_server_failing_with(code, message).await;
	let client = GrpcClient::connect(&url, WireFormat::Rbcf).await.unwrap();
	match timeout(WAIT.to_std(), client.admin("from t", None)).await {
		Ok(Err(error)) => *error.0,
		Ok(Ok(result_sets)) => panic!("expected the admin call to fail, it returned {result_sets:?}"),
		Err(_) => panic!("the admin call did not finish"),
	}
}

#[tokio::test]
async fn a_grpc_status_carrying_json_that_is_not_a_diagnostic_is_a_decode_error() {
	// A JSON body that fails to decode must say DECODE, not hide behind a generic transport error.
	let diagnostic = grpc_admin_error(Code::Internal, r#"{"code":"X","message":"no sources"}"#.to_string()).await;
	assert_eq!(diagnostic.code, "DECODE", "got {diagnostic:?}");
}

#[tokio::test]
async fn a_grpc_status_carrying_plain_text_is_a_transport_error() {
	// Plain text was never a diagnostic, so it must not be reported as a decode failure.
	let diagnostic = grpc_admin_error(Code::Internal, "boom".to_string()).await;
	assert_eq!(diagnostic.code, "TRANSPORT", "got {diagnostic:?}");
}

#[tokio::test]
async fn an_unavailable_grpc_status_is_connection_lost() {
	// Unavailable means the link dropped; callers retry on CONNECTION_LOST and must not see TRANSPORT.
	let diagnostic = grpc_admin_error(Code::Unavailable, "gone".to_string()).await;
	assert_eq!(diagnostic.code, "CONNECTION_LOST", "got {diagnostic:?}");
}

#[tokio::test]
async fn a_grpc_status_carrying_a_diagnostic_with_sources_yields_that_diagnostic_and_its_fragment_text() {
	// The fragment is a range into the sources table, so losing the table would lose the text "t".
	let sent = Diagnostic {
		code: "TEST_001".to_string(),
		rql: Some("from t".to_string()),
		message: "unknown table".to_string(),
		column: None,
		fragment: Fragment::statement("t", 1, 6),
		label: None,
		help: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	};
	let message = to_string(&WithSources {
		value: sent.clone(),
	})
	.unwrap();
	let diagnostic = grpc_admin_error(Code::InvalidArgument, message).await;
	assert_eq!(diagnostic.code, "TEST_001");
	assert_eq!(diagnostic.message, "unknown table");
	assert_eq!(diagnostic.fragment.text(), "t");
	assert_eq!(diagnostic, sent);
}
