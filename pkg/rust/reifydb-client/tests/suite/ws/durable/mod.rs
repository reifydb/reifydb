// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{future::Future, sync::Arc};

use reifydb::{
	ConfigKey, Database, ServerRuntimeConfig, WithSubsystem, server,
	sub_server_ws::acceptor::{Access, WsStreamAcceptor},
};
use reifydb_client::{
	DurableConsumeOptions, DurableRecord, DurableRecords, Value, WireFormat, WsClient, WsClientOptions,
	WsDurableConsumer,
};
use reifydb_value::value::{duration::Duration, queue::claim_count::ClaimCount};
use rustls::crypto::ring::default_provider;
use tokio::{
	net::TcpListener,
	runtime::Runtime,
	spawn,
	time::{sleep, timeout},
};

use crate::common::{cleanup_server, start_server_and_get_ws_port};

mod close;
mod connect;
mod lease;
mod records;
mod settle;

pub const TIMEOUT: Duration = Duration::from_seconds_const(10);
pub const LONG_LEASE: Duration = Duration::from_seconds_const(60);
pub const SHORT_LEASE: Duration = Duration::from_milliseconds_const(500);
pub const LEASE_TIMEOUT_INTERVAL: Duration = Duration::from_milliseconds_const(50);
pub const BACKOFF: Duration = Duration::from_milliseconds_const(100);
pub const QUIET: Duration = Duration::from_milliseconds_const(500);
pub const FEED: &str = "app::feed";

fn create_durable_server() -> Database {
	// Leases never run out on the shared helper's stopped clock, so this server must keep the real one.
	let _ = default_provider().install_default();
	server::memory()
		.with_runtime_config(ServerRuntimeConfig::default())
		.with_config(ConfigKey::QueueLeaseTimeoutInterval, Value::Duration(LEASE_TIMEOUT_INTERVAL))
		.with_flow(|flow| flow)
		.with_ws(|ws| ws.admin_bind_addr("::1:0"))
		.build()
		.unwrap()
}

pub struct Ctx {
	pub port: u16,
	pub root: WsClient,
	pub acceptor: WsStreamAcceptor,
}

pub fn run<F, Fut>(test: F)
where
	F: FnOnce(Ctx) -> Fut,
	Fut: Future<Output = ()>,
{
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_durable_server();
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();
	let acceptor = server.sub_server_ws().unwrap().acceptor();

	runtime.block_on(async {
		let root = connect(port, WireFormat::Results).await;
		root.admin("create namespace app", None).await.unwrap();
		root.admin("create table app::t { id: int32, v: int32 }", None).await.unwrap();
		root.admin(&feed_ddl("feed"), None).await.unwrap();
		test(Ctx {
			port,
			root,
			acceptor,
		})
		.await;
	});

	cleanup_server(Some(server));
}

pub fn feed_ddl(name: &str) -> String {
	format!(
		"create durable subscription app::{name} {{ id: int32, v: int32 }} with {{ queue: {{ retry: {{ attempts: 3, backoff: {BACKOFF} }} }} }} as {{ from app::t map {{ id, v }} }}"
	)
}

pub fn url(port: u16) -> String {
	format!("ws://[::1]:{port}")
}

pub async fn connect(port: u16, format: WireFormat) -> WsClient {
	connect_as(port, format, "mysecrettoken").await
}

pub async fn connect_as(port: u16, format: WireFormat, token: &str) -> WsClient {
	let mut client = WsClient::connect_with_options(&url(port), WsClientOptions::new(format)).await.unwrap();
	client.authenticate(token).await.unwrap();
	client
}

pub async fn create_user(root: &WsClient, name: &str, token: &str) {
	// A fresh user holds no role, so without a connect policy it is refused.
	root.admin(&format!("create user {name}"), None).await.unwrap();
	root.admin(&format!("create authentication for {name} {{ method: token; token: '{token}' }}"), None)
		.await
		.unwrap();
}

pub async fn allow_connect(root: &WsClient, name: &str) {
	root.admin(
		&format!(
			"create durable subscription policy {name}_connect on app::{name} {{ connect: {{ filter {{ true }} }} }}"
		),
		None,
	)
	.await
	.unwrap();
}

pub async fn query_only_port(acceptor: WsStreamAcceptor) -> u16 {
	// The built-in listeners all grant admin access, so a query-only socket must come through the acceptor.
	let listener = TcpListener::bind("[::1]:0").await.unwrap();
	let port = listener.local_addr().unwrap().port();
	spawn(async move {
		while let Ok((stream, peer)) = listener.accept().await {
			acceptor.accept(stream, Some(peer), Access::Query);
		}
	});
	port
}

pub fn options(batch: u32, lease_ttl: Duration) -> DurableConsumeOptions {
	DurableConsumeOptions {
		batch: Some(ClaimCount::new(batch)),
		lease_ttl: Some(lease_ttl),
	}
}

pub async fn insert(root: &WsClient, ids: &[i32]) {
	let rows: Vec<String> = ids.iter().map(|id| format!("{{ id: {id}, v: 0 }}")).collect();
	root.command(&format!("insert app::t [{}]", rows.join(", ")), None).await.unwrap();
}

pub async fn next(consumer: &mut WsDurableConsumer) -> DurableRecords {
	// Records come from the flow and the consumer loop, so the test must wait for them.
	let records = timeout(TIMEOUT.to_std(), consumer.durable_recv())
		.await
		.unwrap_or_else(|_| panic!("expected records within {TIMEOUT}, got none"))
		.unwrap_or_else(|| {
			panic!("expected records, the consumer ended: {:?}", consumer.durable_close_reason())
		});
	assert_eq!(records.decode_error, None, "records must decode");
	assert_eq!(records.durable_consumer_id, consumer.durable_consumer_id());
	records
}

pub async fn nothing_within(consumer: &mut WsDurableConsumer, window: Duration) {
	// Proves an absence: the handle must stay open and silent for the whole window.
	if let Ok(received) = timeout(window.to_std(), consumer.durable_recv()).await {
		match received {
			Some(records) => panic!("expected no records within {window}, got ids {:?}", ids(&records)),
			None => panic!(
				"expected a live consumer, it ended: {:?}",
				consumer.durable_close_reason().map(|reason| &reason.code)
			),
		}
	}
}

pub async fn ended(consumer: &mut WsDurableConsumer) {
	let received = timeout(TIMEOUT.to_std(), consumer.durable_recv())
		.await
		.unwrap_or_else(|_| panic!("expected the consumer to end within {TIMEOUT}"));
	if let Some(records) = received {
		panic!("expected the consumer to end, got ids {:?}", ids(&records));
	}
}

pub fn close_code(consumer: &WsDurableConsumer) -> Option<&str> {
	consumer.durable_close_reason().map(|reason| reason.code.as_str())
}

pub fn only(records: &DurableRecords) -> &DurableRecord {
	assert_eq!(records.len(), 1, "expected one record, got ids {:?}", ids(records));
	records.iter().next().unwrap()
}

pub fn id(record: &DurableRecord) -> i32 {
	match record.value("id") {
		Some(Value::Int32(id)) => *id,
		other => panic!("id must be int32, got {other:?}"),
	}
}

pub fn ids(records: &DurableRecords) -> Vec<i32> {
	records.iter().map(id).collect()
}

pub fn attempt(record: &DurableRecord) -> u32 {
	match record.value("attempt") {
		Some(Value::Uint32(attempt)) => *attempt,
		other => panic!("attempt must be uint32, got {other:?}"),
	}
}

pub fn item(record: &DurableRecord) -> u64 {
	match record.value("item") {
		Some(Value::Uint64(item)) => *item,
		other => panic!("item must be uint64, got {other:?}"),
	}
}

pub fn change(record: &DurableRecord) -> &str {
	match record.value("change") {
		Some(Value::Utf8(change)) => change,
		other => panic!("change must be utf8, got {other:?}"),
	}
}

pub fn source_rownum(record: &DurableRecord) -> u64 {
	match record.value("source_rownum") {
		Some(Value::Uint64(rownum)) => *rownum,
		other => panic!("source_rownum must be uint64, got {other:?}"),
	}
}

pub async fn accept_all(client: &WsClient, records: &DurableRecords) {
	for record in records.iter() {
		records.mark_accept(record);
	}
	let stale = client.durable_acknowledge(records).await.unwrap();
	assert!(stale.is_empty(), "no token may be stale: {stale:?}");
}

pub async fn live_consumer(client: &WsClient, subscription: &str) -> Option<String> {
	// The system table must show exactly the one live consumer of a subscription, or none.
	let found = client
		.query(&format!("from system::subscription::durable filter {{ name == '{subscription}' }}"), None)
		.await
		.unwrap();
	match found[0].column("consumer_id").unwrap().next().unwrap() {
		Value::Utf8(consumer_id) => Some(consumer_id),
		Value::None {
			..
		} => None,
		other => panic!("consumer_id must be utf8 or none, got {other:?}"),
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counters {
	pub depth: u64,
	pub in_flight: u64,
	pub dead: u64,
	pub done: u64,
}

pub async fn counters(root: &WsClient, subscription: &str) -> Counters {
	// Reads the queue counters through the system tables, exactly as an operator would.
	let found = root
		.query(&format!("from system::subscription::durable filter {{ name == '{subscription}' }}"), None)
		.await
		.unwrap();
	let id = match found[0].column("id").unwrap().next().unwrap() {
		Value::Uint64(id) => id,
		other => panic!("id must be uint64, got {other:?}"),
	};
	let result_sets =
		root.query(&format!("from system::queues filter {{ name == 'ds_{id}' }}"), None).await.unwrap();
	let value = |name: &str| match result_sets[0].column(name).unwrap().next().unwrap() {
		Value::Uint64(count) => count,
		other => panic!("{name} must be uint64, got {other:?}"),
	};
	Counters {
		depth: value("depth"),
		in_flight: value("in_flight"),
		dead: value("dead"),
		done: value("done"),
	}
}

pub async fn await_counters(root: &WsClient, subscription: &str, want: impl Fn(&Counters) -> bool) -> Counters {
	// Counters move after the commit and the flow is asynchronous, so one read must not be trusted.
	let poll = async {
		loop {
			let current = counters(root, subscription).await;
			if want(&current) {
				return current;
			}
			sleep(Duration::from_milliseconds_const(10).to_std()).await;
		}
	};
	match timeout(TIMEOUT.to_std(), poll).await {
		Ok(current) => current,
		Err(_) => panic!("counters never matched, last {:?}", counters(root, subscription).await),
	}
}
