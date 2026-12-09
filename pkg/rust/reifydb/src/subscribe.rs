// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::id::subscription::SubscriptionId;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sub_subscription::store::{SubscriptionStore, batches::Batches};
use reifydb_value::value::frame::frame::Frame;

/// A handle obtained before `Database::stop()` is stale afterwards; re-attach to the same id with
/// `Database::subscription`. Hydration-snapshot batches drain ahead of any forward commit log the store
/// buffers, so a subscriber observes the current state before subsequent changes.
pub struct Subscription {
	id: SubscriptionId,
	store: Arc<SubscriptionStore>,
	prelude: Mutex<Vec<Frame>>,
}

impl Subscription {
	#[cfg(feature = "sub_flow")]
	pub(crate) fn new(id: SubscriptionId, store: Arc<SubscriptionStore>, prelude: Vec<Frame>) -> Self {
		Self {
			id,
			store,
			prelude: Mutex::new(prelude),
		}
	}

	pub fn id(&self) -> SubscriptionId {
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
			out.extend(self
				.store
				.drain(&self.id, Batches::new(remaining))
				.into_iter()
				.map(|(op, layout, rows)| {
					let columns = collect_batch(&layout, &rows).unwrap_or_else(|error| {
						panic!("subscription {} staged rows do not collect into a frame: {error}", self.id.0)
					});
					Frame::from(columns).with_op(op)
				}));
		}
		out
	}
}
