// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine::ephemeral_subscription::{EphemeralSubscriptionServiceRef, HydrateError};
use reifydb_model::{
	common::CommitVersion,
	interface::{catalog::id::ephemeral_subscription::EphemeralSubscriptionId, change::StagedBatch},
};
use reifydb_transaction::multi::lease::VersionLeaseGuard;
use reifydb_value::value::{
	duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows, identity::IdentityId,
};
#[cfg(not(reifydb_single_threaded))]
use tokio::task::spawn_blocking;

pub fn run_hydrate_sync(
	service: EphemeralSubscriptionServiceRef,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	identity: IdentityId,
	lease: VersionLeaseGuard,
	rows_max: HydrationRows,
) -> Result<(CommitVersion, Vec<StagedBatch>, Duration), HydrateError> {
	let outcome = service.hydrate(ephemeral_subscription_id, identity, lease, rows_max)?;

	Ok((outcome.version, outcome.batches, outcome.total))
}

#[cfg(not(reifydb_single_threaded))]
pub async fn run_hydrate(
	service: EphemeralSubscriptionServiceRef,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	identity: IdentityId,
	lease: VersionLeaseGuard,
	rows_max: HydrationRows,
) -> Result<(CommitVersion, Vec<StagedBatch>, Duration), HydrateError> {
	spawn_blocking(move || run_hydrate_sync(service, ephemeral_subscription_id, identity, lease, rows_max))
		.await
		.map_err(|e| HydrateError::Internal(e.to_string()))?
}
