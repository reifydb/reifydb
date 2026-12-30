// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::CommitVersion, interface::ephemeral_subscription::EphemeralSubscriptionPositionRow};
use reifydb_subscription::store::EphemeralSubscriptionStore;

use crate::tracker::{EphemeralSubscriptionPositionTracker, EphemeralSubscriptionSourceTracker};

pub(crate) fn compute_ephemeral_subscription_positions(
	source_tracker: &EphemeralSubscriptionSourceTracker,
	position_tracker: &EphemeralSubscriptionPositionTracker,
	store: &EphemeralSubscriptionStore,
) -> Vec<EphemeralSubscriptionPositionRow> {
	let source_versions = source_tracker.all();
	let positions = position_tracker.all();

	let mut rows = Vec::new();

	for ephemeral_subscription_id in store.active_ephemeral_subscriptions() {
		let ephemeral_subscription_version =
			positions.get(&ephemeral_subscription_id).copied().unwrap_or(CommitVersion(0)).0;

		for (object_id, version) in &source_versions {
			let lag = version.0.saturating_sub(ephemeral_subscription_version);
			rows.push(EphemeralSubscriptionPositionRow {
				ephemeral_subscription_id,
				object_id: *object_id,
				lag,
			});
		}
	}

	rows
}
