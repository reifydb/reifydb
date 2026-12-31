// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub use reifydb_codec::wire::WireFormat;

#[cfg(any(feature = "ws", feature = "grpc"))]
mod changes;
#[cfg(any(feature = "ws", feature = "grpc"))]
pub mod client;
#[cfg(all(feature = "dst", reifydb_single_threaded))]
pub mod dst;
#[cfg(any(feature = "ws", feature = "grpc"))]
pub mod durable_subscription;
#[cfg(any(feature = "ws", feature = "grpc", all(feature = "dst", reifydb_single_threaded)))]
pub mod ephemeral_subscription;
#[cfg(any(feature = "http", feature = "ws", feature = "grpc"))]
pub mod error;
#[cfg(feature = "grpc")]
pub mod grpc;
#[cfg(feature = "http")]
pub mod http;
#[cfg(any(feature = "ws", feature = "grpc"))]
mod reconnect;
#[cfg(any(feature = "ws", feature = "grpc"))]
pub mod reconnect_attempts;
#[cfg(any(feature = "http", feature = "ws"))]
mod session;
#[cfg(feature = "ws")]
mod utils;
#[cfg(any(feature = "http", feature = "ws"))]
mod wire;
#[cfg(feature = "ws")]
pub mod ws;

#[cfg(any(feature = "http", feature = "ws"))]
use std::collections::HashMap;
#[cfg(any(feature = "http", feature = "ws", feature = "grpc"))]
use std::sync::Arc;

#[cfg(all(feature = "dst", reifydb_single_threaded))]
pub use dst::DstClient;
#[cfg(any(feature = "ws", feature = "grpc"))]
pub use durable_subscription::{DurableConsumeOptions, DurableRecord, DurableRecords};
#[cfg(any(feature = "ws", feature = "grpc", all(feature = "dst", reifydb_single_threaded)))]
pub use ephemeral_subscription::{EphemeralSubscribeItem, EphemeralSubscriptionConfig, Linger, Throttle};
#[cfg(any(feature = "http", feature = "ws", feature = "grpc"))]
pub use error::ClientError;
#[cfg(feature = "grpc")]
pub use grpc::{
	GrpcChange, GrpcClient, GrpcClientOptions, GrpcDurableConsumer, GrpcEphemeralSubscription, RawChangePayload,
};
#[cfg(feature = "http")]
pub use http::HttpClient;
#[cfg(any(feature = "ws", feature = "grpc"))]
use reconnect_attempts::ReconnectAttempts;
pub use reifydb_client_derive::FromRows;
pub use reifydb_codec as codec;
#[cfg(any(feature = "http", feature = "ws"))]
use reifydb_codec::json::{to::value_to_json, wire_type::WireValueType};
pub use reifydb_codec::result_set::{
	ResultSet,
	extract::ResultSetError,
	from_rows::FromRowsError,
	row::{ResultSetRow, ResultSetRows},
	rows::Rows,
};
pub use reifydb_value as value;
#[cfg(any(feature = "http", feature = "ws"))]
use reifydb_value::value::ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax};
#[cfg(any(feature = "http", feature = "ws", feature = "grpc"))]
use reifydb_value::value::queue::claim_count::ClaimCount;
#[cfg(any(feature = "http", feature = "ws"))]
use reifydb_value::value::value_type::type_spec::TypeSpec;
pub use reifydb_value::{
	params::Params,
	value::{
		Value,
		iso::{IsoDate, IsoDateTime, IsoDuration, IsoTime},
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		try_from::{FromValueError, TryFromValue, TryFromValueCoerce},
		value_type::ValueType,
	},
};
#[cfg(any(feature = "http", feature = "ws", feature = "grpc"))]
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
#[cfg(any(feature = "http", feature = "ws"))]
pub use wire::{
	DurableSubscriptionAcknowledgeRequest, DurableSubscriptionAcknowledgedResponse,
	DurableSubscriptionCancelRequest, DurableSubscriptionCancelledResponse, DurableSubscriptionConsumeRequest,
	DurableSubscriptionConsumingResponse, DurableSubscriptionExtendRequest, DurableSubscriptionExtendedResponse,
	ServerPush, WireChangeEntry, WireChangePayload, WireDurableSubscriptionClosedPayload,
	WireDurableSubscriptionRecordsPayload, WireEphemeralSubscriptionClosedPayload,
};
#[cfg(feature = "ws")]
pub use ws::{WsClient, WsClientOptions, WsDurableConsumer, WsEphemeralSubscription};

#[cfg_attr(any(feature = "http", feature = "ws"), derive(Serialize, Deserialize))]
#[derive(Debug, Clone)]
pub struct ResponseMeta {
	pub fingerprint: String,
	pub duration: String,
	#[cfg_attr(
		any(feature = "http", feature = "ws"),
		serde(default, with = "wire::version_text::optional", skip_serializing_if = "Option::is_none")
	)]
	pub commit_version: Option<u64>,
	#[cfg_attr(any(feature = "http", feature = "ws"), serde(with = "wire::version_text"))]
	pub written_version: u64,
	#[cfg_attr(any(feature = "http", feature = "ws"), serde(with = "wire::version_text"))]
	pub durable_version: u64,
}

#[derive(Debug)]
pub struct AdminResult {
	pub result_sets: Vec<ResultSet>,
	pub meta: Option<ResponseMeta>,
}

#[derive(Debug)]
pub struct CommandResult {
	pub result_sets: Vec<ResultSet>,
	pub meta: Option<ResponseMeta>,
}

#[derive(Debug)]
pub struct QueryResult {
	pub result_sets: Vec<ResultSet>,
	pub meta: Option<ResponseMeta>,
}

#[derive(Debug, Clone)]
pub struct LoginResult {
	pub token: String,
	pub identity: String,
}

#[cfg(any(feature = "ws", feature = "grpc"))]
#[derive(Clone)]
pub struct ReconnectOptions {
	pub reconnect_attempts_max: ReconnectAttempts,
	pub reconnect_delay_ms: u64,
	pub connect_timeout_ms: u64,
	pub on_disconnect: Option<Arc<dyn Fn() + Send + Sync>>,
	pub on_reconnect: Option<Arc<dyn Fn() + Send + Sync>>,
}

#[cfg(any(feature = "ws", feature = "grpc"))]
impl Default for ReconnectOptions {
	fn default() -> Self {
		Self {
			reconnect_attempts_max: ReconnectAttempts::new(5),
			reconnect_delay_ms: 1000,
			connect_timeout_ms: 30_000,
			on_disconnect: None,
			on_reconnect: None,
		}
	}
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct WireValue {
	#[serde(rename = "type")]
	pub r#type: WireValueType,
	pub value: JsonValue,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WireParams {
	Ordinal(Vec<WireValue>),
	Named(HashMap<String, WireValue>),
}

// a Rust Value has no Some wrapper, so a client can send a none of T but not a Some(None) of Option(T)
#[cfg(any(feature = "http", feature = "ws"))]
fn value_to_wire(value: Value) -> WireValue {
	let mut value = value;
	while let Value::Any(inner) = value {
		value = *inner;
	}
	let r#type = TypeSpec {
		value_type: value.get_type(),
		optional: value.is_none(),
	};
	let json = value_to_json(&value, &r#type);
	WireValue {
		r#type: WireValueType(r#type),
		value: json,
	}
}

#[cfg(any(feature = "http", feature = "ws"))]
pub fn params_to_wire(params: Params) -> Option<WireParams> {
	match params {
		Params::None => None,
		Params::Ordinal(values) => {
			Some(WireParams::Ordinal(Arc::unwrap_or_clone(values).into_iter().map(value_to_wire).collect()))
		}
		Params::Named(map) => Some(WireParams::Named(
			Arc::unwrap_or_clone(map).into_iter().map(|(k, v)| (k, value_to_wire(v))).collect(),
		)),
	}
}

#[cfg(feature = "ws")]
fn ephemeral_subscription_options_to_wire(config: &EphemeralSubscriptionConfig) -> WireEphemeralSubscribeOptions {
	WireEphemeralSubscribeOptions {
		hydrate: config.hydrate,
		rows_max: config.rows_max,
		throttle: config.throttle.map(|throttle| value_to_wire(Value::Duration(throttle.duration()))),
		linger: config.linger.map(|linger| value_to_wire(Value::Duration(linger.duration()))),
	}
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct Request {
	pub id: String,
	#[serde(flatten)]
	pub payload: RequestPayload,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum RequestPayload {
	Auth(AuthRequest),
	Admin(AdminRequest),
	Command(CommandRequest),
	Query(QueryRequest),
	EphemeralSubscriptionSubscribe(EphemeralSubscriptionSubscribeRequest),
	EphemeralSubscriptionUnsubscribe(EphemeralSubscriptionUnsubscribeRequest),
	Call(CallRequest),
	QueueClaim(WsQueueClaimRequest),
	DurableSubscriptionConsume(DurableSubscriptionConsumeRequest),
	DurableSubscriptionAcknowledge(DurableSubscriptionAcknowledgeRequest),
	DurableSubscriptionExtend(DurableSubscriptionExtendRequest),
	DurableSubscriptionCancel(DurableSubscriptionCancelRequest),
	Logout,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct AdminRequest {
	pub rql: String,
	pub params: Option<WireParams>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub format: Option<WireFormat>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct AuthRequest {
	#[serde(skip_serializing_if = "Option::is_none")]
	pub token: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub method: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub credentials: Option<HashMap<String, String>>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct CommandRequest {
	pub rql: String,
	pub params: Option<WireParams>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub format: Option<WireFormat>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct QueryRequest {
	pub rql: String,
	pub params: Option<WireParams>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub format: Option<WireFormat>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct WireEphemeralSubscribeOptions {
	#[serde(skip_serializing_if = "Option::is_none")]
	pub hydrate: Option<HydrateRows>,
	#[serde(skip_serializing_if = "Option::is_none")]
	#[serde(rename = "max_rows")]
	pub rows_max: Option<RowsMax>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub throttle: Option<WireValue>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub linger: Option<WireValue>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct EphemeralSubscriptionSubscribeRequest {
	pub ephemeral_subscriptions: Vec<WireEphemeralSubscribeItem>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub format: Option<WireFormat>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct EphemeralSubscriptionUnsubscribeRequest {
	pub ephemeral_subscription_ids: Vec<String>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct WireEphemeralSubscribeItem {
	pub rql: String,
	pub options: WireEphemeralSubscribeOptions,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct CallRequest {
	pub name: String,
	pub params: Option<WireParams>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub format: Option<WireFormat>,
}

#[cfg(any(feature = "http", feature = "ws", feature = "grpc"))]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueueClaimRequest {
	pub queue: String,
	pub worker: String,
	#[serde(skip_serializing_if = "Option::is_none", rename = "max_n")]
	pub count_max: Option<ClaimCount>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub lease_ttl: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub wait_for: Option<String>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct WsQueueClaimRequest {
	pub queue: String,
	pub worker: String,
	#[serde(skip_serializing_if = "Option::is_none", rename = "max_n")]
	pub count_max: Option<ClaimCount>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub lease_ttl: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub wait_for: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub format: Option<WireFormat>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct Response {
	pub id: String,
	#[serde(flatten)]
	pub payload: ResponsePayload,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum ResponsePayload {
	Auth(AuthResponse),
	Err(ErrResponse),
	Admin(AdminResponse),
	Command(CommandResponse),
	Query(QueryResponse),
	EphemeralSubscriptionSubscribed(EphemeralSubscriptionSubscribedResponse),
	EphemeralSubscriptionUnsubscribed(EphemeralSubscriptionUnsubscribedResponse),
	Call(CallResponse),
	DurableSubscriptionConsuming(DurableSubscriptionConsumingResponse),
	DurableSubscriptionAcknowledged(DurableSubscriptionAcknowledgedResponse),
	DurableSubscriptionExtended(DurableSubscriptionExtendedResponse),
	DurableSubscriptionCancelled(DurableSubscriptionCancelledResponse),
	Logout(LogoutResponsePayload),
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct AdminResponse {
	pub content_type: String,
	pub body: JsonValue,
	#[serde(default)]
	pub meta: Option<ResponseMeta>,
}

#[cfg(any(feature = "http", feature = "ws"))]
use reifydb_value::{error::Diagnostic, fragment::sources::WithSources};

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct AuthResponse {
	#[serde(skip_serializing_if = "Option::is_none")]
	pub status: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub token: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub identity: Option<String>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct ErrResponse {
	pub diagnostic: WithSources<Diagnostic>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct CommandResponse {
	pub content_type: String,
	pub body: JsonValue,
	#[serde(default)]
	pub meta: Option<ResponseMeta>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct QueryResponse {
	pub content_type: String,
	pub body: JsonValue,
	#[serde(default)]
	pub meta: Option<ResponseMeta>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct CallResponse {
	pub content_type: String,
	pub body: JsonValue,
	#[serde(default)]
	pub meta: Option<ResponseMeta>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct EphemeralSubscriptionSubscribedResponse {
	pub ephemeral_subscriptions: Vec<EphemeralSubscriptionInfo>,
}

#[cfg_attr(any(feature = "http", feature = "ws"), derive(Serialize, Deserialize))]
#[derive(Debug, Clone)]
pub struct EphemeralSubscriptionInfo {
	pub index: usize,
	pub ephemeral_subscription_id: String,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct EphemeralSubscriptionUnsubscribedResponse {
	pub ephemeral_subscription_ids: Vec<String>,
}

#[cfg(any(feature = "http", feature = "ws"))]
#[derive(Debug, Serialize, Deserialize)]
pub struct LogoutResponsePayload {
	pub status: String,
}

#[cfg_attr(any(feature = "http", feature = "ws"), derive(Serialize, Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
	Insert,
	Update,
	Remove,
	Enter,
	Leave,
}

#[derive(Debug, Clone)]
pub struct ResultSetChange {
	pub kind: ChangeKind,
	pub result_set: ResultSet,
}

#[cfg_attr(any(feature = "http", feature = "ws"), derive(Serialize, Deserialize))]
#[derive(Debug, Clone)]
pub struct ChangePayload {
	pub ephemeral_subscription_id: String,
	pub content_type: String,
	pub body: JsonValue,
	#[cfg_attr(any(feature = "http", feature = "ws"), serde(skip, default))]
	pub changes: Vec<ResultSetChange>,
	#[cfg_attr(any(feature = "http", feature = "ws"), serde(skip, default))]
	pub decode_error: Option<String>,
}

#[cfg(all(test, any(feature = "http", feature = "ws")))]
mod tests;
