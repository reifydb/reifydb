// SPDX-License-Identifier: Apache-2.0

use reifydb_codec::frame::Frame;
use reifydb_codec::{
	frame::{encode::encode_frames, options::EncodeOptions},
	wire::WireFormat as ClientWireFormat,
};
use reifydb_core::interface::catalog::id::subscription::SubscriptionId;
use reifydb_sub_core::wire_sink::{ChangeDelivery, SubscribedEntry, WireSink};
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_value::error::Diagnostic;
use tokio::sync::mpsc;
use tonic::Status;
use tracing::warn;

use crate::generated::{
	ChangeEntry, ChangeEvent, SubscribedEvent, SubscribedItem, SubscriptionClosedEvent, SubscriptionEvent,
	subscription_event,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WireFormat {
	#[default]
	Rbcf,
}

pub type SubscriptionRegistry = reifydb_sub_core::registry::SubscriptionRegistry<GrpcWireSink>;

#[derive(Clone)]
pub struct GrpcWireSink {
	tx: mpsc::UnboundedSender<Result<SubscriptionEvent, Status>>,
}

impl GrpcWireSink {
	pub fn new(tx: mpsc::UnboundedSender<Result<SubscriptionEvent, Status>>) -> Self {
		Self {
			tx,
		}
	}

	fn send(&self, event: subscription_event::Event) -> DeliveryResult {
		let event = SubscriptionEvent {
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

	fn send_subscribed(&self, subscriptions: &[SubscribedEntry]) -> DeliveryResult {
		self.send(subscription_event::Event::Subscribed(SubscribedEvent {
			subscriptions: subscriptions
				.iter()
				.map(|entry| SubscribedItem {
					index: entry.index as u32,
					subscription_id: entry.subscription_id.to_string(),
				})
				.collect(),
		}))
	}

	fn send_change(&self, format: Self::Format, entries: Vec<(SubscriptionId, Vec<Frame>)>) -> ChangeDelivery {
		let mut encoded = Vec::with_capacity(entries.len());
		let mut failed = Vec::new();
		for (sub_id, frames) in entries {
			match encode_change_payload(frames, format) {
				Ok(rbcf) => encoded.push(ChangeEntry {
					subscription_id: sub_id.to_string(),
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
				self.send(subscription_event::Event::Change(ChangeEvent {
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

	fn send_subscription_closed(
		&self,
		subscription_id: SubscriptionId,
		_reason: Option<Diagnostic>,
	) -> DeliveryResult {
		self.send(subscription_event::Event::SubscriptionClosed(SubscriptionClosedEvent {
			subscription_id: subscription_id.to_string(),
		}))
	}
}

pub fn encode_change_payload(frames: Vec<Frame>, _format: WireFormat) -> Result<Vec<u8>, Status> {
	encode_frames(&frames, &EncodeOptions::fast())
		.map_err(|e| Status::internal(format!("failed to RBCF-encode change: {}", e)))
}

#[cfg(test)]
mod tests;
