// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine::ephemeral_subscription::{EphemeralSubscriptionServiceRef, HydrateError, acquire_hand_off_lease};
use reifydb_model::{common::CommitVersion, interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId};
use reifydb_subscription::delivery::EphemeralSubscriptionDelivery;
use reifydb_transaction_api::{multi::lease::VersionLeaseGuard, staged::StagedCommit};
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::debug;

#[cfg(not(reifydb_single_threaded))]
use crate::{cleanup::cleanup_ephemeral_subscription, hydrate::run_hydrate};
#[cfg(reifydb_single_threaded)]
use crate::{cleanup::cleanup_ephemeral_subscription_sync, hydrate::run_hydrate_sync};
use crate::{
	handler::{
		EphemeralSubscribeError, LocalHydration,
		register::{abort_warming, rollback_local_ephemeral_subscriptions, unregister_all},
	},
	host::EphemeralSubscribeContext,
	registry::{EphemeralSubscriptionRegistry, PromoteResult},
	wire_sink::{ChangeDelivery, WireSink},
};

const ENDED_BY_THE_SERVER: &str = "ESUBS_";

#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn hydrate_locals<S: WireSink, E>(
	ctx: &EphemeralSubscribeContext,
	identity: IdentityId,
	sink: &S,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	format: S::Format,
	ephemeral_subscription_ids: &[EphemeralSubscriptionId],
	local_hydrations: &[LocalHydration],
) -> Result<Result<(), EphemeralSubscribeError<E>>, ValueError> {
	let hydrating: Vec<EphemeralSubscriptionId> = local_hydrations
		.iter()
		.filter(|(_, _, rows, _)| rows.hydrate.is_some())
		.map(|(sub_id, _, _, _)| *sub_id)
		.collect();
	if !hydrating.is_empty() {
		let lease = match acquire_hand_off_lease(ctx.engine(), &hydrating) {
			Ok((_, lease)) => lease,
			Err(e) => {
				let code = if e.0.code == "TXN_012" {
					"HYDRATION_VERSION_EVICTED"
				} else {
					"PIN_VERSION_FAILED"
				};
				unregister_all(registry, ephemeral_subscription_ids);
				rollback_local_ephemeral_subscriptions(ctx.engine(), local_hydrations).await?;
				return Ok(Err(EphemeralSubscribeError::LeaseFailed {
					code,
					message: e.to_string(),
				}));
			}
		};
		for (sub_id, _, rows, _) in local_hydrations {
			if rows.hydrate.is_none() {
				continue;
			}
			if let Err(err) = run_ephemeral_subscription_hydrate(
				ctx,
				registry,
				sink,
				*sub_id,
				identity,
				lease.clone(),
				format,
			)
			.await?
			{
				unregister_all(registry, ephemeral_subscription_ids);
				rollback_local_ephemeral_subscriptions(ctx.engine(), local_hydrations).await?;
				let index = ephemeral_subscription_ids
					.iter()
					.position(|id| id == sub_id)
					.expect("every local hydration belongs to a subscription of this call");
				return Ok(Err(err.into_ephemeral_subscribe_error(index)));
			}
		}
	} else {
		for (sub_id, _, _, _) in local_hydrations {
			let _ = registry.promote_to_live(*sub_id);
		}
	}
	Ok(Ok(()))
}

#[allow(clippy::too_many_arguments)]
async fn run_ephemeral_subscription_hydrate<S: WireSink>(
	ctx: &EphemeralSubscribeContext,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	sink: &S,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	identity: IdentityId,
	lease: VersionLeaseGuard,
	format: S::Format,
) -> Result<Result<(), EphemeralSubscriptionHydrateError>, ValueError> {
	let service: EphemeralSubscriptionServiceRef = match ctx.engine().services().ioc.resolve() {
		Ok(s) => s,
		Err(e) => {
			abort_warming(ctx.engine(), registry, ephemeral_subscription_id).await?;
			return Ok(Err(EphemeralSubscriptionHydrateError {
				kind: EphemeralSubscriptionHydrateErrorKind::ServiceUnavailable(e.to_string()),
			}));
		}
	};

	#[cfg(not(reifydb_single_threaded))]
	let hydrated = run_hydrate(service, ephemeral_subscription_id, identity, lease).await;
	#[cfg(reifydb_single_threaded)]
	let hydrated = run_hydrate_sync(service, ephemeral_subscription_id, identity, lease);

	let (version, batches, total): (CommitVersion, StagedCommit, Duration) = match hydrated {
		Ok(t) => t,
		Err(HydrateError::Engine(reason)) if reason.0.code.starts_with(ENDED_BY_THE_SERVER) => {
			registry.terminate(&ephemeral_subscription_id, *reason.0);
			abort_warming(ctx.engine(), registry, ephemeral_subscription_id).await?;
			return Ok(Ok(()));
		}
		Err(err) => {
			let is_open = registry.ephemeral_unsubscribe(ephemeral_subscription_id);
			abort_warming(ctx.engine(), registry, ephemeral_subscription_id).await?;
			if !is_open {
				return Ok(Ok(()));
			}
			return Ok(Err(EphemeralSubscriptionHydrateError {
				kind: EphemeralSubscriptionHydrateErrorKind::Failed(err),
			}));
		}
	};

	if !batches.is_empty() {
		let row_count: usize = batches.iter().map(|batch| batch.rows.len()).sum();
		debug!(
			ephemeral_subscription_id = ephemeral_subscription_id.0,
			version = version.0,
			total_us = total.microseconds().unwrap_or(0),
			row_count = row_count,
			"hydrate completed"
		);
		match sink.send_change(format, vec![(ephemeral_subscription_id, vec![batches])]) {
			ChangeDelivery::Delivered {
				failed,
			} if failed.contains(&ephemeral_subscription_id) => {
				registry.close(ephemeral_subscription_id);
				#[cfg(not(reifydb_single_threaded))]
				cleanup_ephemeral_subscription(ctx.engine(), ephemeral_subscription_id).await?;
				#[cfg(reifydb_single_threaded)]
				cleanup_ephemeral_subscription_sync(ctx.engine(), ephemeral_subscription_id)?;
				return Ok(Ok(()));
			}
			ChangeDelivery::Delivered {
				..
			}
			| ChangeDelivery::Disconnected => {}
		}
	}

	Ok(match registry.promote_to_live(ephemeral_subscription_id) {
		PromoteResult::Promoted(_) | PromoteResult::NotWarming | PromoteResult::NotFound => Ok(()),
		PromoteResult::Overflowed => Err(EphemeralSubscriptionHydrateError {
			kind: EphemeralSubscriptionHydrateErrorKind::Backpressure,
		}),
	})
}

struct EphemeralSubscriptionHydrateError {
	kind: EphemeralSubscriptionHydrateErrorKind,
}

enum EphemeralSubscriptionHydrateErrorKind {
	ServiceUnavailable(String),
	Failed(HydrateError),
	Backpressure,
}

impl EphemeralSubscriptionHydrateError {
	fn into_ephemeral_subscribe_error<E>(self, index: usize) -> EphemeralSubscribeError<E> {
		match self.kind {
			EphemeralSubscriptionHydrateErrorKind::ServiceUnavailable(msg) => {
				EphemeralSubscribeError::HydrationServiceUnavailable(msg)
			}
			EphemeralSubscriptionHydrateErrorKind::Failed(err) => {
				EphemeralSubscribeError::HydrationFailed {
					index,
					error: err,
				}
			}
			EphemeralSubscriptionHydrateErrorKind::Backpressure => {
				EphemeralSubscribeError::HydrationBackpressure
			}
		}
	}
}
