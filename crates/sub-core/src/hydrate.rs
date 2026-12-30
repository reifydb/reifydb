// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine_api::ephemeral_subscription::{EphemeralSubscriptionServiceRef, HydrateError};
use reifydb_model::{common::CommitVersion, interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId};
use reifydb_transaction_api::{multi::lease::VersionLeaseGuard, staged::StagedCommit};
use reifydb_value::value::{duration::Duration, identity::IdentityId};
#[cfg(not(reifydb_single_threaded))]
use tokio::task::spawn_blocking;

pub fn run_hydrate_sync(
	service: EphemeralSubscriptionServiceRef,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	identity: IdentityId,
	lease: VersionLeaseGuard,
) -> Result<(CommitVersion, StagedCommit, Duration), HydrateError> {
	let outcome = service.hydrate(ephemeral_subscription_id, identity, lease)?;

	Ok((outcome.version, outcome.batches, outcome.total))
}

#[cfg(not(reifydb_single_threaded))]
pub async fn run_hydrate(
	service: EphemeralSubscriptionServiceRef,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	identity: IdentityId,
	lease: VersionLeaseGuard,
) -> Result<(CommitVersion, StagedCommit, Duration), HydrateError> {
	spawn_blocking(move || run_hydrate_sync(service, ephemeral_subscription_id, identity, lease))
		.await
		.map_err(|e| HydrateError::Internal(e.to_string()))?
}
