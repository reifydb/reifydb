// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	frame::{Frame, encode::encode_frames, options::EncodeOptions},
	json::to::convert_frames,
	wire::WireFormat as ClientWireFormat,
};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_sub_core::{
	envelope::encode_rbcf_change_envelope,
	wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink, frames_of},
};
use reifydb_sub_server::{
	format::WireFormat,
	response::{CONTENT_TYPE_FRAMES, CONTENT_TYPE_JSON, resolve_change_json},
};
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_transaction::staged::StagedCommit;
use reifydb_value::{error::Diagnostic, value::uuid::Uuid7};
use serde_json::{Value as JsonValue, from_str, json};
use tokio::sync::mpsc;
use tracing::{instrument, warn};

use crate::response::{ChangeEntry, DurableSubscriptionRecordsPayload};

pub type ConnectionId = Uuid7;

pub type EphemeralSubscriptionRegistry = reifydb_sub_core::registry::EphemeralSubscriptionRegistry<WsWireSink>;

#[derive(Debug, Clone)]
pub enum PushMessage {
	ChangeJson {
		entries: Vec<ChangeEntry>,
	},

	ChangeRbcf {
		envelope: Vec<u8>,
	},

	EphemeralSubscriptionClosed {
		ephemeral_subscription_id: EphemeralSubscriptionId,
		reason: Option<Diagnostic>,
	},

	DurableRecordsJson {
		payload: DurableSubscriptionRecordsPayload,
	},

	DurableRecordsRbcf {
		envelope: Vec<u8>,
	},

	DurableSubscriptionClosed {
		consumer_id: String,
		reason: Option<Diagnostic>,
	},
}

#[derive(Clone)]
pub struct WsWireSink {
	pub push_tx: mpsc::UnboundedSender<PushMessage>,
}

impl WsWireSink {
	pub fn new(push_tx: mpsc::UnboundedSender<PushMessage>) -> Self {
		Self {
			push_tx,
		}
	}
}

impl WireSink for WsWireSink {
	type Format = WireFormat;

	fn client_wire_format(format: Self::Format) -> ClientWireFormat {
		match format {
			WireFormat::Rbcf => ClientWireFormat::Rbcf,
			WireFormat::Json | WireFormat::Frames => ClientWireFormat::Rbcf,
		}
	}

	fn send_ephemeral_subscribed(&self, _ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult {
		DeliveryResult::Delivered
	}

	#[instrument(name = "server::ws_encode", level = "trace", skip_all, fields(entries = entries.len()))]
	fn send_change(
		&self,
		format: Self::Format,
		entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
	) -> ChangeDelivery {
		let (message, failed) = encode_entries(format, entries);
		if let Some(message) = message
			&& self.push_tx.send(message).is_err()
		{
			return ChangeDelivery::Disconnected;
		}
		ChangeDelivery::Delivered {
			failed,
		}
	}

	fn send_ephemeral_subscription_closed(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		reason: Option<Diagnostic>,
	) -> DeliveryResult {
		if self.push_tx
			.send(PushMessage::EphemeralSubscriptionClosed {
				ephemeral_subscription_id,
				reason,
			})
			.is_ok()
		{
			DeliveryResult::Delivered
		} else {
			DeliveryResult::Disconnected
		}
	}
}

pub fn encode_entries(
	format: WireFormat,
	entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
) -> (Option<PushMessage>, Vec<EphemeralSubscriptionId>) {
	let mut failed = Vec::new();
	let message = match format {
		WireFormat::Rbcf => {
			let mut encoded = Vec::with_capacity(entries.len());
			for (sub_id, commits) in entries {
				match encode_frames(&frames_of(sub_id, commits), &EncodeOptions::fast()) {
					Ok(rbcf) => encoded.push((sub_id.to_string(), rbcf)),
					Err(e) => {
						warn!("Failed to RBCF-encode change for {}, closing it: {}", sub_id, e);
						failed.push(sub_id);
					}
				}
			}
			(!encoded.is_empty()).then(|| PushMessage::ChangeRbcf {
				envelope: encode_rbcf_change_envelope(&encoded),
			})
		}
		WireFormat::Frames | WireFormat::Json => {
			let mut encoded = Vec::with_capacity(entries.len());
			for (sub_id, commits) in entries {
				match encode_json_entry(format, sub_id, frames_of(sub_id, commits)) {
					Ok(entry) => encoded.push(entry),
					Err(e) => {
						warn!("Failed to encode change for {}, closing it: {}", sub_id, e);
						failed.push(sub_id);
					}
				}
			}
			(!encoded.is_empty()).then(|| PushMessage::ChangeJson {
				entries: encoded,
			})
		}
	};
	(message, failed)
}

fn encode_json_entry(
	format: WireFormat,
	sub_id: EphemeralSubscriptionId,
	frames: Vec<Frame>,
) -> Result<ChangeEntry, String> {
	Ok(match format {
		WireFormat::Json => {
			let resolved = resolve_change_json(frames)?;
			ChangeEntry {
				ephemeral_subscription_id: sub_id.to_string(),
				content_type: CONTENT_TYPE_JSON.to_string(),
				body: from_str(&resolved.body).unwrap_or(JsonValue::String(resolved.body)),
			}
		}
		WireFormat::Frames | WireFormat::Rbcf => ChangeEntry {
			ephemeral_subscription_id: sub_id.to_string(),
			content_type: CONTENT_TYPE_FRAMES.to_string(),
			body: json!({ "frames": convert_frames(&frames).map_err(|e| e.to_string())? }),
		},
	})
}

#[cfg(test)]
pub mod tests;
