// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_codec::frame::Frame;
use reifydb_model::{
	error::diagnostic::ephemeral_subscription::ephemeral_subscription_lagged,
	interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sub_subscription_ephemeral::store::{EphemeralSubscriptionStore, commits::Commits};
use reifydb_transaction::staged::StagedBatch;
use reifydb_value::error::Diagnostic;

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

	/// Why the server ended this subscription, `None` while it runs. Nothing more arrives after an end: release it
	/// with `cleanup_ephemeral_subscription_sync` and subscribe again.
	pub fn ended(&self) -> Option<Diagnostic> {
		self.store.failure(&self.id).or_else(|| {
			self.store.overrun(&self.id).map(|overrun| {
				ephemeral_subscription_lagged(self.id.0, self.store.capacity(&self.id), overrun)
			})
		})
	}

	/// Each frame carries its op on `Frame::op` (Insert=1, Update=2, Remove=3, Enter=4, Leave=5).
	/// `max` counts commits. Frames come back in delivery order and are removed from the buffer, hydration-snapshot
	/// ones ahead of forward commit log ones.
	pub fn drain(&self, max: usize) -> Vec<Frame> {
		if max == 0 {
			return Vec::new();
		}
		let mut out: Vec<Frame> = mem::take(&mut *self.prelude.lock());
		let remaining = match out.is_empty() {
			true => max,
			false => max - 1,
		};
		out.extend(self.store.drain(&self.id, Commits::new(remaining)).into_iter().flatten().map(
			|StagedBatch {
			         op,
			         layout,
			         rows,
			         ..
			 }| {
				let frame = Frame::new(&layout, rows).unwrap_or_else(|error| {
					panic!(
						"subscription {} staged rows do not collect into a frame: {error}",
						self.id.0
					)
				});
				frame.with_op(op)
			},
		));
		out
	}
}
