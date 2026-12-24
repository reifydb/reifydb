// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::frame::Frame;
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sub_subscription_ephemeral::store::{EphemeralSubscriptionStore, batches::Batches};

/// A handle obtained before `Database::stop()` is stale afterwards; re-attach to the same id with
/// `Database::ephemeral_subscription`. Hydration-snapshot batches drain ahead of any forward commit log the store
/// buffers, so a subscriber observes the current state before subsequent changes.
pub struct EphemeralSubscription {
	id: EphemeralSubscriptionId,
	store: Arc<EphemeralSubscriptionStore>,
	prelude: Mutex<Vec<Frame>>,
}

impl EphemeralSubscription {
	#[cfg(feature = "sub_flow")]
	pub(crate) fn new(
		id: EphemeralSubscriptionId,
		store: Arc<EphemeralSubscriptionStore>,
		prelude: Vec<Frame>,
	) -> Self {
		Self {
			id,
			store,
			prelude: Mutex::new(prelude),
		}
	}

	pub fn id(&self) -> EphemeralSubscriptionId {
		self.id
	}

	pub fn overrun(&self) -> Option<u16> {
		self.store.overrun(&self.id)
	}

	/// Each frame carries its op on `Frame::op` (Insert=1, Update=2, Remove=3). Batches come back
	/// in delivery order and are removed from the buffer, hydration-snapshot ones ahead of
	/// forward commit log ones.
	pub fn drain(&self, max: usize) -> Vec<Frame> {
		let mut out: Vec<Frame> = Vec::new();
		{
			let mut prelude = self.prelude.lock();
			if !prelude.is_empty() {
				let take = max.min(prelude.len());
				out.extend(prelude.drain(..take));
			}
		}
		if out.len() < max {
			let remaining = max - out.len();
			out.extend(self.store.drain(&self.id, Batches::new(remaining)).into_iter().map(
				|(op, layout, rows)| {
					let frame = Frame::new(&layout, rows).unwrap_or_else(|error| {
						panic!(
							"subscription {} staged rows do not collect into a frame: {error}",
							self.id.0
						)
					});
					frame.with_op(op)
				},
			));
		}
		out
	}
}
