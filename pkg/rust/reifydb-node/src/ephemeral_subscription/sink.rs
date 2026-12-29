// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb::{
	codec::{
		result_set::{encode::encode_result_sets, options::EncodeOptions},
		wire::WireFormat as ClientWireFormat,
	},
	model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId,
	runtime::sync::mutex::Mutex,
	sub_core::{
		envelope::encode_rbcf_change_envelope,
		wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink, result_sets_of},
	},
	subscription::delivery::DeliveryResult,
	transaction::staged::StagedCommit,
	value::error::Diagnostic,
};
use reifydb_codec::result_set::ResultSet;
use tracing::warn;

/// The only format this transport speaks.
///
/// The WebSocket transport also carries json and results because a browser may ask for them over a
/// url. Nothing can ask this transport for anything: the caller is a node process that already
/// links the rbcf decoder, so a second encoding would be untested weight.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rbcf;

/// One thing the sink has to hand back to node.
///
/// Changes are already encoded because their byte layout is the contract clients decode against.
/// A close notification is not: it carries one id and no offsets, so there is nothing for a
/// second encoder to get subtly wrong, and node can surface it as a plain value.
pub enum NodePush {
	Change {
		envelope: Vec<u8>,
	},
	Closed {
		ephemeral_subscription_id: EphemeralSubscriptionId,
	},
}

/// Holds what the subscription machinery produced until node asks for it.
///
/// The WebSocket sink owns the sending half of a channel and a task drains it. There is no task
/// here on purpose: under dst the calling thread is the only one that runs anything, so delivery
/// has to be something the caller pulls rather than something a loop pushes.
#[derive(Clone)]
pub struct NodeWireSink {
	queue: Arc<Mutex<VecDeque<NodePush>>>,
}

impl NodeWireSink {
	pub fn new() -> Self {
		Self {
			queue: Arc::new(Mutex::new(VecDeque::new())),
		}
	}

	/// Takes everything queued so far, leaving the sink empty.
	pub fn drain(&self) -> Vec<NodePush> {
		let mut queue = self.queue.lock();
		queue.drain(..).collect()
	}

	pub fn pending(&self) -> usize {
		self.queue.lock().len()
	}

	#[inline]
	fn push(&self, message: NodePush) -> DeliveryResult {
		self.queue.lock().push_back(message);
		DeliveryResult::Delivered
	}
}

impl Default for NodeWireSink {
	fn default() -> Self {
		Self::new()
	}
}

impl WireSink for NodeWireSink {
	type Format = Rbcf;

	fn client_wire_format(_format: Self::Format) -> ClientWireFormat {
		ClientWireFormat::Rbcf
	}

	fn send_ephemeral_subscribed(&self, _ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult {
		DeliveryResult::Delivered
	}

	fn send_change(
		&self,
		_format: Self::Format,
		entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
	) -> ChangeDelivery {
		let mut encoded: Vec<(String, Vec<u8>)> = Vec::with_capacity(entries.len());
		let mut failed = Vec::new();
		for (sub_id, commits) in entries {
			match encode(&result_sets_of(sub_id, commits), sub_id) {
				Some(rbcf) => encoded.push((sub_id.to_string(), rbcf)),
				None => failed.push(sub_id),
			}
		}
		if !encoded.is_empty() {
			self.push(NodePush::Change {
				envelope: encode_rbcf_change_envelope(&encoded),
			});
		}
		ChangeDelivery::Delivered {
			failed,
		}
	}

	fn send_ephemeral_subscription_closed(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		_reason: Option<Diagnostic>,
	) -> DeliveryResult {
		self.push(NodePush::Closed {
			ephemeral_subscription_id,
		})
	}
}

#[inline]
fn encode(result_sets: &[ResultSet], sub_id: EphemeralSubscriptionId) -> Option<Vec<u8>> {
	match encode_result_sets(result_sets, &EncodeOptions::fast()) {
		Ok(bytes) => Some(bytes),
		Err(e) => {
			warn!("Failed to RBCF-encode change for {}: {}", sub_id, e);
			None
		}
	}
}
