// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::wire::WireFormat as ClientWireFormat;
use reifydb_core::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_value::{error::Diagnostic, value::frame::frame::Frame};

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

pub trait WireSink: Clone + Send + Sync + 'static {
	type Format: Copy + PartialEq + Send + Sync + Debug + 'static;

	fn client_wire_format(format: Self::Format) -> ClientWireFormat;

	fn send_ephemeral_subscribed(&self, ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult;

	fn send_change(
		&self,
		format: Self::Format,
		entries: Vec<(EphemeralSubscriptionId, Vec<Frame>)>,
	) -> ChangeDelivery;

	fn send_ephemeral_subscription_closed(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		reason: Option<Diagnostic>,
	) -> DeliveryResult;
}
