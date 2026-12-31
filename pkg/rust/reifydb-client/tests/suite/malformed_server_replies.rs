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
	EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient, HttpClient, QueryResult, ResponseMeta,
	WireFormat, ws::WsClient,
};
use reifydb_codec::result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions, rows::Rows};
use reifydb_testing_core::rows::{layout_of, rows_of};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::{Fragment, sources::WithSources},
	value::{
		Value as RowValue,
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use reqwest::Body as ReplyBody;
use rustls::crypto::ring::default_provider;
use serde_json::{Value, from_str, json, to_string};
use tokio::{
	io::{AsyncReadExt, AsyncWriteExt},
	net::TcpListener,
	spawn,
	time::timeout,
};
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

const MALFORMED: [(&str, &str); 6] = [
	("x-commit-version", "abc"),
	("x-written-version", "abc"),
	("x-durable-version", "abc"),
	("x-durable-version", "-1"),
	("x-durable-version", "1.5"),
	("x-durable-version", "18446744073709551616"),
];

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

type Headers = Vec<(&'static str, &'static str)>;

fn reply_headers(changed: &str, text: Option<&'static str>) -> Headers {
	// Only the changed header may differ from a good reply, otherwise another header could cause the error.
	let good = [
		("x-fingerprint", "0x01"),
		("x-duration", "1ms"),
		("x-commit-version", "12"),
		("x-written-version", "11"),
		("x-durable-version", "10"),
	];
	good.into_iter()
		.filter_map(|(name, value)| match name == changed {
			true => text.map(|text| (name, text)),
			false => Some((name, value)),
		})
		.collect()
}

async fn http_query(headers: Headers, format: WireFormat) -> Result<QueryResult, ValueError> {
	let _ = default_provider().install_default();
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let body = match format {
		WireFormat::Rbcf => one_row_rbcf(),
		_ => br#"{"results":[]}"#.to_vec(),
	};
	let lines: String = headers.iter().map(|(name, value)| format!("{name}: {value}\r\n")).collect();
	let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n{lines}\r\n", body.len());
	spawn(async move {
		let (mut stream, _) = listener.accept().await.unwrap();
		let mut chunk = [0u8; 4096];
		let _ = stream.read(&mut chunk).await.unwrap();
		stream.write_all(head.as_bytes()).await.unwrap();
		stream.write_all(&body).await.unwrap();
		while stream.read(&mut chunk).await.is_ok_and(|read| read > 0) {}
	});
	let client = HttpClient::connect(&format!("http://{address}"), format).await.unwrap();
	timeout(WAIT.to_std(), client.query_with_meta("from test::t", None)).await.expect("the query must finish")
}

#[derive(Clone)]
struct OneRowGrpcServer {
	headers: Headers,
}

impl NamedService for OneRowGrpcServer {
	const NAME: &'static str = "reifydb.v1.ReifyDB";
}

impl Service<GrpcRequest<Body>> for OneRowGrpcServer {
	type Response = GrpcResponse<Body>;
	type Error = Infallible;
	type Future = Ready<Result<Self::Response, Infallible>>;

	fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
		Poll::Ready(Ok(()))
	}

	fn call(&mut self, _: GrpcRequest<Body>) -> Self::Future {
		// The frame is a zero flag, a big endian length and field 1 as bytes, otherwise tonic rejects it.
		let rbcf = one_row_rbcf();
		assert!(rbcf.len() < 128 * 128, "the length must fit a two byte varint");
		let mut message = vec![0x0a, (rbcf.len() % 128) as u8 | 0x80, (rbcf.len() / 128) as u8];
		message.extend_from_slice(&rbcf);
		let mut frame = vec![0u8];
		frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
		frame.extend_from_slice(&message);
		let mut reply =
			GrpcResponse::builder().header("content-type", "application/grpc").header("grpc-status", "0");
		for (name, value) in &self.headers {
			reply = reply.header(*name, *value);
		}
		ready(Ok(reply.body(Body::new(ReplyBody::from(frame))).unwrap()))
	}
}

async fn grpc_query(headers: Headers) -> Result<QueryResult, ValueError> {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let service = OneRowGrpcServer {
		headers,
	};
	spawn(async move {
		Server::builder().add_service(service).serve_with_incoming(TcpIncoming::from(listener)).await.unwrap();
	});
	let client = GrpcClient::connect(&format!("http://{address}"), WireFormat::Rbcf).await.unwrap();
	timeout(WAIT.to_std(), client.query_with_meta("from test::t", None)).await.expect("the query must finish")
}

fn assert_unreadable(result: Result<QueryResult, ValueError>, name: &str, received: &str) {
	// The write may have landed, so the error must blame the reply and name what was received.
	let diagnostic = match result {
		Ok(reply) => panic!("expected {name} to fail the request, got {:?}", reply.meta),
		Err(error) => *error.0,
	};
	assert_eq!(diagnostic.code, "DECODE", "got {diagnostic:?}");
	for part in ["the reply could not be read", name, received] {
		assert!(diagnostic.message.contains(part), "{part:?} must be in {:?}", diagnostic.message);
	}
}

fn assert_versions(meta: Option<ResponseMeta>, commit_version: Option<u64>) {
	let meta = meta.expect("a good reply must carry its meta");
	assert_eq!(meta.commit_version, commit_version);
	assert_eq!(meta.written_version, 11);
	assert_eq!(meta.durable_version, 10);
}

#[tokio::test]
async fn an_http_reply_without_its_written_version_fails_the_request() {
	// A default would be a made-up mark, so a reply that lost its written version must never read as a good one.
	for format in [WireFormat::Results, WireFormat::Rbcf] {
		let result = http_query(reply_headers("x-written-version", None), format).await;
		assert_unreadable(result, "x-written-version", "missing");
	}
}

#[tokio::test]
async fn an_http_reply_without_its_durable_version_fails_the_request() {
	// A default would be a made-up mark, so a reply that lost its durable version must never read as a good one.
	for format in [WireFormat::Results, WireFormat::Rbcf] {
		let result = http_query(reply_headers("x-durable-version", None), format).await;
		assert_unreadable(result, "x-durable-version", "missing");
	}
}

#[tokio::test]
async fn an_http_reply_with_malformed_version_text_fails_the_request() {
	// Text that is no version must fail, otherwise a caller waits on or trusts a number the server never sent.
	for (name, text) in MALFORMED {
		for format in [WireFormat::Results, WireFormat::Rbcf] {
			let result = http_query(reply_headers(name, Some(text)), format).await;
			assert_unreadable(result, name, text);
		}
	}
}

#[tokio::test]
async fn an_http_reply_without_a_commit_version_is_readable_and_reports_none() {
	// A query commits nothing, so only this version may be absent without failing the request.
	for format in [WireFormat::Results, WireFormat::Rbcf] {
		let result = http_query(reply_headers("x-commit-version", None), format).await;
		assert_versions(result.unwrap().meta, None);
	}
	for format in [WireFormat::Results, WireFormat::Rbcf] {
		let result = http_query(reply_headers("", None), format).await;
		assert_versions(result.unwrap().meta, Some(12));
	}
}

#[tokio::test]
async fn an_http_reply_without_a_fingerprint_or_duration_carries_no_meta_and_no_error() {
	// Meta is optional as a whole, so a reply that carries none must still deliver its rows.
	for name in ["x-fingerprint", "x-duration"] {
		for format in [WireFormat::Results, WireFormat::Rbcf] {
			let result = http_query(reply_headers(name, None), format).await;
			assert!(result.unwrap().meta.is_none(), "{name} is missing, so there must be no meta");
		}
	}
}

#[tokio::test]
async fn a_grpc_reply_without_its_written_version_fails_the_request() {
	// A default would be a made-up mark, so a reply that lost its written version must never read as a good one.
	let result = grpc_query(reply_headers("x-written-version", None)).await;
	assert_unreadable(result, "x-written-version", "missing");
}

#[tokio::test]
async fn a_grpc_reply_without_its_durable_version_fails_the_request() {
	// A default would be a made-up mark, so a reply that lost its durable version must never read as a good one.
	let result = grpc_query(reply_headers("x-durable-version", None)).await;
	assert_unreadable(result, "x-durable-version", "missing");
}

#[tokio::test]
async fn a_grpc_reply_with_malformed_version_text_fails_the_request() {
	// Text that is no version must fail, otherwise a caller waits on or trusts a number the server never sent.
	for (name, text) in MALFORMED {
		let result = grpc_query(reply_headers(name, Some(text))).await;
		assert_unreadable(result, name, text);
	}
}

#[tokio::test]
async fn a_grpc_reply_without_a_commit_version_is_readable_and_reports_none() {
	// A query commits nothing, so only this version may be absent without failing the request.
	let result = grpc_query(reply_headers("x-commit-version", None)).await;
	assert_versions(result.unwrap().meta, None);
	let result = grpc_query(reply_headers("", None)).await;
	assert_versions(result.unwrap().meta, Some(12));
}

#[tokio::test]
async fn a_grpc_reply_without_a_fingerprint_or_duration_carries_no_meta_and_no_error() {
	// Meta is optional as a whole, so a reply that carries none must still deliver its rows.
	for name in ["x-fingerprint", "x-duration"] {
		let result = grpc_query(reply_headers(name, None)).await;
		assert!(result.unwrap().meta.is_none(), "{name} is missing, so there must be no meta");
	}
}
