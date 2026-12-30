// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::{result_set::ResultSet, wire::WireFormat as ClientWireFormat};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_transaction_api::staged::{StagedBatch, StagedCommit};
use reifydb_value::error::{Diagnostic, ValueError};

#[derive(Debug, Clone)]
pub struct EphemeralSubscribedEntry {
	pub index: usize,
	pub ephemeral_subscription_id: EphemeralSubscriptionId,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ChangeDelivery {
	Delivered {
		failed: Vec<EphemeralSubscriptionId>,
	},
	Disconnected,
}

pub fn result_sets_of(
	ephemeral_subscription_id: EphemeralSubscriptionId,
	commits: Vec<StagedCommit>,
) -> Vec<ResultSet> {
	commits.into_iter()
		.flatten()
		.map(StagedBatch::into_result_set)
		.collect::<Result<_, ValueError>>()
		.unwrap_or_else(|error| {
			panic!(
				"subscription {} staged rows do not collect into a result set: {error}",
				ephemeral_subscription_id.0
			)
		})
}

pub trait WireSink: Clone + Send + Sync + 'static {
	type Format: Copy + PartialEq + Send + Sync + Debug + 'static;

	fn client_wire_format(format: Self::Format) -> ClientWireFormat;

	fn send_ephemeral_subscribed(&self, ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult;

	fn send_change(
		&self,
		format: Self::Format,
		entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
	) -> ChangeDelivery;

	fn send_ephemeral_subscription_closed(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		reason: Option<Diagnostic>,
	) -> DeliveryResult;
}
