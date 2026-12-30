// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions},
	wire::WireFormat as ClientWireFormat,
};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_sub_core::wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink, result_sets_of};
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::{error::Diagnostic, fragment::sources::WithSources};
use serde_json::to_string as to_json;
use tokio::sync::mpsc;
use tonic::Status;
use tracing::warn;

use crate::generated::{
	ChangeEntry, ChangeEvent, EphemeralSubscribedEvent, EphemeralSubscribedItem, EphemeralSubscriptionClosedEvent,
	EphemeralSubscriptionEvent, ephemeral_subscription_event,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WireFormat {
	#[default]
	Rbcf,
}

pub type EphemeralSubscriptionRegistry = reifydb_sub_core::registry::EphemeralSubscriptionRegistry<GrpcWireSink>;

#[derive(Clone)]
pub struct GrpcWireSink {
	tx: mpsc::UnboundedSender<Result<EphemeralSubscriptionEvent, Status>>,
}

impl GrpcWireSink {
	pub fn new(tx: mpsc::UnboundedSender<Result<EphemeralSubscriptionEvent, Status>>) -> Self {
		Self {
			tx,
		}
	}

	fn send(&self, event: ephemeral_subscription_event::Event) -> DeliveryResult {
		let event = EphemeralSubscriptionEvent {
			event: Some(event),
		};
		if self.tx.send(Ok(event)).is_ok() {
			DeliveryResult::Delivered
		} else {
			DeliveryResult::Disconnected
		}
	}
}

impl WireSink for GrpcWireSink {
	type Format = WireFormat;

	fn client_wire_format(_format: Self::Format) -> ClientWireFormat {
		ClientWireFormat::Rbcf
	}

	fn send_ephemeral_subscribed(&self, ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult {
		self.send(ephemeral_subscription_event::Event::EphemeralSubscribed(EphemeralSubscribedEvent {
			ephemeral_subscriptions: ephemeral_subscriptions
				.iter()
				.map(|entry| EphemeralSubscribedItem {
					index: entry.index as u32,
					ephemeral_subscription_id: entry.ephemeral_subscription_id.to_string(),
				})
				.collect(),
		}))
	}

	fn send_change(
		&self,
		format: Self::Format,
		entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
	) -> ChangeDelivery {
		let mut encoded = Vec::with_capacity(entries.len());
		let mut failed = Vec::new();
		for (sub_id, commits) in entries {
			match encode_change_payload(result_sets_of(sub_id, commits), format) {
				Ok(rbcf) => encoded.push(ChangeEntry {
					ephemeral_subscription_id: sub_id.to_string(),
					rbcf,
				}),
				Err(status) => {
					warn!(
						"Failed to encode change for {}, closing it: {}",
						sub_id,
						status.message()
					);
					failed.push(sub_id);
				}
			}
		}
		if !encoded.is_empty()
			&& matches!(
				self.send(ephemeral_subscription_event::Event::Change(ChangeEvent {
					entries: encoded,
				})),
				DeliveryResult::Disconnected
			) {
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
		self.send(ephemeral_subscription_event::Event::EphemeralSubscriptionClosed(
			EphemeralSubscriptionClosedEvent {
				ephemeral_subscription_id: ephemeral_subscription_id.to_string(),
				reason: reason.map(|value| {
					to_json(&WithSources {
						value,
					})
					.expect("Failed to serialize the close reason")
				}),
			},
		))
	}
}

pub fn encode_change_payload(result_sets: Vec<ResultSet>, _format: WireFormat) -> Result<Vec<u8>, Status> {
	encode_result_sets(&result_sets, &EncodeOptions::fast())
		.map_err(|e| Status::internal(format!("failed to RBCF-encode change: {}", e)))
}

#[cfg(test)]
mod tests;
