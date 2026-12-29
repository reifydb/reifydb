// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{error::Error, future::Future, sync::Arc};

use reifydb::{
	Database,
	runtime::context::clock::{Clock, MockClock},
};
use reifydb_client::{
	ChangePayload, EphemeralSubscribeItem, EphemeralSubscriptionConfig, WireFormat, WsClient,
	WsEphemeralSubscription,
};
use reifydb_codec::json::wire_type::from_json as type_from_json;
use reifydb_value::value::duration::Duration;
use tokio::{runtime::Runtime, time::timeout};

use crate::common::{
	cleanup_server, create_server_instance, create_server_instance_with_clock, start_server_and_get_ws_port,
};

mod basic;
mod call_mixed_op;
mod close_reason;
mod data_types;
mod filtered;
mod integration;
mod multiple;
mod notifications;
mod reconnect;
mod shaping;
mod stress;
mod unsubscribe;

/// Create a unique test table name to avoid conflicts between tests
pub fn unique_table_name(prefix: &str) -> String {
	let timestamp = Clock::Real.now().to_nanos();
	format!("{}_{}", prefix, timestamp % 1_000_000_000)
}

/// Create a test table with given columns in the 'test' namespace
pub async fn create_test_table(client: &WsClient, name: &str, columns: &[(&str, &str)]) -> Result<(), Box<dyn Error>> {
	// Create namespace if needed (ignore error if exists)
	let _ = client.admin("create namespace test", None).await;

	let cols = columns.iter().map(|(name, typ)| format!("{}: {}", name, typ)).collect::<Vec<_>>().join(", ");

	client.admin(&format!("create table test::{} {{ {} }}", name, cols), None).await?;
	Ok(())
}

pub async fn recv_with_timeout(sub: &mut WsEphemeralSubscription, timeout_ms: u64) -> Option<ChangePayload> {
	timeout(Duration::from_milliseconds(timeout_ms as i64).unwrap().to_std(), sub.ephemeral_recv())
		.await
		.ok()
		.flatten()
}

pub async fn recv_multiple_with_timeout(
	sub: &mut WsEphemeralSubscription,
	count: usize,
	timeout_ms: u64,
) -> Vec<ChangePayload> {
	let mut results = Vec::new();
	let deadline = tokio::time::Instant::now() + Duration::from_milliseconds(timeout_ms as i64).unwrap().to_std();

	while results.len() < count {
		let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
		if remaining.is_zero() {
			break;
		}

		match timeout(remaining, sub.ephemeral_recv()).await {
			Ok(Some(change)) => results.push(change),
			Ok(None) => break,
			Err(_) => break,
		}
	}

	results
}

/// A column extracted from the JSON body of a ChangePayload.
pub struct JsonColumn {
	pub name: String,
	pub r#type: String,
	pub payload: Vec<String>,
}

/// The wire renders a column type as a descriptor object, so a test that wants to name the type
/// has to read it back through the wire's own reader. A parse failure panics rather than yielding
/// an empty name: a type the wire cannot describe is a defect, not a column without a type.
fn column_type(column: &serde_json::Value) -> String {
	let Some(value) = column.get("type") else {
		panic!("column is missing a type: {column}");
	};
	match type_from_json(value) {
		Ok(ty) => ty.to_string(),
		Err(e) => panic!("column type is not a type descriptor: {e}"),
	}
}

/// Body shape: `{ "results": [{ "op": ..., "columns": [...] }] }` where each column
/// is `{ "name": "...", "type": {"id": "..."}, "payload": [...] }`.
pub fn extract_columns(body: &serde_json::Value) -> Vec<JsonColumn> {
	let result_sets = body.get("results").and_then(|f| f.as_array());
	let result_set = result_sets.and_then(|f| f.first());
	let columns = result_set.and_then(|f| f.get("columns")).and_then(|c| c.as_array());
	match columns {
		Some(cols) => cols
			.iter()
			.map(|c| JsonColumn {
				name: c.get("name").and_then(|n| n.as_str()).unwrap_or("").to_string(),
				r#type: column_type(c),
				payload: c
					.get("payload")
					.and_then(|d| d.as_array())
					.map(|arr| {
						arr.iter()
							.map(|v| match v {
								serde_json::Value::String(s) => s.clone(),
								serde_json::Value::Number(n) => n.to_string(),
								serde_json::Value::Bool(b) => b.to_string(),
								serde_json::Value::Null => "null".to_string(),
								other => other.to_string(),
							})
							.collect()
					})
					.unwrap_or_default(),
			})
			.collect(),
		None => Vec::new(),
	}
}

pub fn find_column(body: &serde_json::Value, name: &str) -> Option<JsonColumn> {
	extract_columns(body).into_iter().find(|c| c.name == name)
}

/// The op rides the result set, not a column, so every row in a result set shares it.
/// Encoding: 1=insert, 2=update, 3=delete.
pub fn get_op_value(body: &serde_json::Value, _row_index: usize) -> Option<i32> {
	body.get("results")
		.and_then(|f| f.as_array())
		.and_then(|f| f.first())
		.and_then(|f| f.get("op"))
		.and_then(|o| o.as_i64())
		.map(|o| o as i32)
}

/// Row numbers ride the `#rownum` column, so a result set without that column has none.
pub fn get_row_numbers(body: &serde_json::Value) -> Vec<u64> {
	find_column(body, "#rownum")
		.map(|column| column.payload.iter().map(|v| v.parse().expect("a row number is a u64")).collect())
		.unwrap_or_default()
}

pub struct EphemeralSubscriptionTestHarness;

impl EphemeralSubscriptionTestHarness {
	pub fn run<F, Fut>(test_fn: F)
	where
		F: Fn(TestContext) -> Fut + Send + Sync,
		Fut: Future<Output = Result<(), Box<dyn Error>>>,
	{
		Self::run_on(create_server_instance, test_fn)
	}

	/// The mock clock starts at 0; advancing it past a configured window makes the poller flush
	/// the buffered change, which is what keeps throttle and linger tests deterministic.
	#[allow(dead_code)]
	pub fn run_with_clock<F, Fut>(test_fn: F)
	where
		F: Fn(TestContext, MockClock) -> Fut + Send + Sync,
		Fut: Future<Output = Result<(), Box<dyn Error>>>,
	{
		let runtime = Arc::new(Runtime::new().unwrap());
		let _guard = runtime.enter();
		let clock = MockClock::from_millis(0);
		let mut server = create_server_instance_with_clock(&runtime, clock.clone());
		let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

		runtime.block_on(async {
			let mut client =
				WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
			client.authenticate("mysecrettoken").await.unwrap();

			let ctx = TestContext::new(client);
			test_fn(ctx, clock).await.unwrap();
		});

		cleanup_server(Some(server));
	}

	fn run_on<F, Fut>(make_server: fn(&Arc<Runtime>) -> Database, test_fn: F)
	where
		F: Fn(TestContext) -> Fut + Send + Sync,
		Fut: Future<Output = Result<(), Box<dyn Error>>>,
	{
		let runtime = Arc::new(Runtime::new().unwrap());
		let _guard = runtime.enter();
		let mut server = make_server(&runtime);
		let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

		runtime.block_on(async {
			let mut client =
				WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
			client.authenticate("mysecrettoken").await.unwrap();

			let ctx = TestContext::new(client);
			test_fn(ctx).await.unwrap();
		});

		cleanup_server(Some(server));
	}
}

pub struct TestContext {
	pub client: WsClient,
	table_prefix: String,
	subscription: Option<WsEphemeralSubscription>,
}

impl TestContext {
	fn new(client: WsClient) -> Self {
		Self {
			client,
			table_prefix: unique_table_name("t"),
			subscription: None,
		}
	}

	pub async fn rql(&self, query: &str) -> Result<(), Box<dyn Error>> {
		self.client.command(query, None).await?;
		Ok(())
	}

	/// Returns the prefixed table name, which is what the other helpers expect.
	pub async fn create_table(&self, name: &str, columns: &str) -> Result<String, Box<dyn Error>> {
		let full_name = format!("{}_{}", self.table_prefix, name);
		let _ = self.client.admin("create namespace test", None).await;
		self.client.admin(&format!("create table test::{} {{ {} }}", full_name, columns), None).await?;
		Ok(full_name)
	}

	/// Keeps the handle so `recv` reads it; returns its subscription id.
	pub async fn ephemeral_subscribe(
		&mut self,
		table: &str,
		config: EphemeralSubscriptionConfig,
	) -> Result<String, Box<dyn Error>> {
		let rql = format!("from test::{}", table);
		let sub =
			self.client.ephemeral_subscribe(&[EphemeralSubscribeItem::new(&rql, config)]).await?.remove(0);
		let sub_id = sub.ephemeral_subscription_id().to_string();
		self.subscription = Some(sub);
		Ok(sub_id)
	}

	/// Insert rows using RQL: `INSERT test::table [{row1}, {row2}]`
	pub async fn insert(&self, table: &str, rows: &str) -> Result<(), Box<dyn Error>> {
		self.client.command(&format!("INSERT test::{} [{}]", table, rows), None).await?;
		Ok(())
	}

	/// Update rows: `UPDATE test::table { new_vals } FILTER {cond}`
	pub async fn update(&self, table: &str, filter: &str, map: &str) -> Result<(), Box<dyn Error>> {
		self.client
			.command(&format!("UPDATE test::{} {{ {} }} FILTER {{{}}}", table, map, filter), None)
			.await?;
		Ok(())
	}

	/// Delete rows: `DELETE test::table FILTER {cond}`
	pub async fn delete(&self, table: &str, filter: &str) -> Result<(), Box<dyn Error>> {
		self.client.command(&format!("DELETE test::{} FILTER {{{}}}", table, filter), None).await?;
		Ok(())
	}

	/// Receive next change notification with 5s timeout
	pub async fn recv(&mut self) -> Option<ChangePayload> {
		self.recv_within(5000).await
	}

	/// Receive next change notification on the subscribed handle within `timeout_ms`.
	pub async fn recv_within(&mut self, timeout_ms: u64) -> Option<ChangePayload> {
		let sub = self.subscription.as_mut().expect("subscribe before receiving");
		recv_with_timeout(sub, timeout_ms).await
	}

	/// Unsubscribe and close the client
	pub async fn close(self, sub_id: &str) -> Result<(), Box<dyn Error>> {
		self.client.ephemeral_unsubscribe(&[sub_id]).await?;
		self.client.close().await?;
		Ok(())
	}
}
