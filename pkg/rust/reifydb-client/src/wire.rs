// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::wire::WireFormat;
use reifydb_value::{error::Diagnostic, fragment::sources::WithSources, value::queue::claim_count::ClaimCount};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

#[derive(Debug, Serialize, Deserialize)]
pub struct DurableSubscriptionConsumeRequest {
	pub subscription: String,
	pub worker: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub batch: Option<ClaimCount>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub lease_ttl: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub format: Option<WireFormat>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DurableSubscriptionAcknowledgeRequest {
	pub consumer_id: String,
	pub accept: Vec<String>,
	pub release: Vec<String>,
	pub reject: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DurableSubscriptionExtendRequest {
	pub consumer_id: String,
	pub tokens: Vec<String>,
	pub by: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DurableSubscriptionCancelRequest {
	pub consumer_ids: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DurableSubscriptionConsumingResponse {
	pub consumer_id: String,
	pub subscription: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DurableSubscriptionAcknowledgedResponse {
	pub consumer_id: String,
	pub stale: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DurableSubscriptionExtendedResponse {
	pub consumer_id: String,
	pub stale: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DurableSubscriptionCancelledResponse {
	pub consumer_ids: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum ServerPush {
	EphemeralSubscriptionChange(WireChangePayload),
	EphemeralSubscriptionClosed(WireEphemeralSubscriptionClosedPayload),
	DurableSubscriptionRecords(WireDurableSubscriptionRecordsPayload),
	DurableSubscriptionClosed(WireDurableSubscriptionClosedPayload),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireChangePayload {
	pub entries: Vec<WireChangeEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireChangeEntry {
	pub ephemeral_subscription_id: String,
	pub content_type: String,
	pub body: JsonValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireEphemeralSubscriptionClosedPayload {
	pub ephemeral_subscription_id: String,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reason: Option<WithSources<Diagnostic>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireDurableSubscriptionRecordsPayload {
	pub consumer_id: String,
	pub content_type: String,
	pub body: JsonValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireDurableSubscriptionClosedPayload {
	pub consumer_id: String,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reason: Option<WithSources<Diagnostic>>,
}

pub(crate) mod version_text {
	use serde::{Deserialize, Deserializer, Serializer, de::Error};

	pub(crate) fn serialize<S: Serializer>(version: &u64, serializer: S) -> Result<S::Ok, S::Error> {
		serializer.collect_str(version)
	}

	pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
		String::deserialize(deserializer)?.parse().map_err(D::Error::custom)
	}

	pub(crate) mod optional {
		use serde::{Deserializer, Serializer};

		use super::{deserialize as read_text, serialize as write_text};

		pub(crate) fn serialize<S: Serializer>(
			version: &Option<u64>,
			serializer: S,
		) -> Result<S::Ok, S::Error> {
			match version {
				Some(version) => write_text(version, serializer),
				None => serializer.serialize_none(),
			}
		}

		pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
			read_text(deserializer).map(Some)
		}
	}
}
