// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::wire::WireFormat as ClientWireFormat;
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_sub_core::wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink};
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::error::Diagnostic;

use crate::ws::queue::{ChangeQueue, SubscriptionEnd};

pub type GraphqlSubscriptionRegistry = reifydb_sub_core::registry::EphemeralSubscriptionRegistry<GraphqlWireSink>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Commits;

#[derive(Clone)]
pub struct GraphqlWireSink {
	pub queue: ChangeQueue,
}

impl WireSink for GraphqlWireSink {
	type Format = Commits;

	fn client_wire_format(_format: Commits) -> ClientWireFormat {
		ClientWireFormat::Rbcf
	}

	fn send_ephemeral_subscribed(&self, _ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult {
		DeliveryResult::Delivered
	}

	fn send_change(
		&self,
		_format: Commits,
		entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
	) -> ChangeDelivery {
		let mut failed = Vec::new();
		for (ephemeral_subscription_id, commits) in entries {
			if !self.queue.push(commits) {
				failed.push(ephemeral_subscription_id);
			}
		}
		ChangeDelivery::Delivered {
			failed,
		}
	}

	fn send_ephemeral_subscription_closed(
		&self,
		_ephemeral_subscription_id: EphemeralSubscriptionId,
		reason: Option<Diagnostic>,
	) -> DeliveryResult {
		self.queue.end(match reason {
			Some(reason) => SubscriptionEnd::Ended(reason),
			None => SubscriptionEnd::Closed,
		});
		DeliveryResult::Delivered
	}
}
