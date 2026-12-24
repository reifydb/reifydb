// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::frame::Frame;
use reifydb_engine::ephemeral_subscription::{EphemeralSubscriptionServiceRef, HydrateError, acquire_hand_off_lease};
use reifydb_model::{
	common::CommitVersion,
	interface::{catalog::id::ephemeral_subscription::EphemeralSubscriptionId, change::StagedBatch},
};
use reifydb_transaction::multi::lease::VersionLeaseGuard;
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows, identity::IdentityId},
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
	effective_rows_max: &HashMap<EphemeralSubscriptionId, HydrationRows>,
	server_cap: HydrationRows,
) -> Result<Result<(), EphemeralSubscribeError<E>>, ValueError> {
	let hydrating: Vec<EphemeralSubscriptionId> =
		local_hydrations.iter().filter(|(_, _, h, _)| h.enabled).map(|(sub_id, _, _, _)| *sub_id).collect();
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
		for (sub_id, rql, hydration, _) in local_hydrations {
			if !hydration.enabled {
				continue;
			}
			let rows_max = *effective_rows_max.get(sub_id).unwrap_or(&server_cap);
			if let Err(err) = run_ephemeral_subscription_hydrate(
				ctx,
				registry,
				sink,
				*sub_id,
				rql,
				identity,
				lease.clone(),
				rows_max,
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
	rql: &str,
	identity: IdentityId,
	lease: VersionLeaseGuard,
	rows_max: HydrationRows,
	format: S::Format,
) -> Result<Result<(), EphemeralSubscriptionHydrateError>, ValueError> {
	let service: EphemeralSubscriptionServiceRef = match ctx.engine().services().ioc.resolve() {
		Ok(s) => s,
		Err(e) => {
			abort_warming(ctx.engine(), registry, ephemeral_subscription_id).await?;
			return Ok(Err(EphemeralSubscriptionHydrateError {
				rql: rql.to_string(),
				rows_max,
				kind: EphemeralSubscriptionHydrateErrorKind::ServiceUnavailable(e.to_string()),
			}));
		}
	};

	#[cfg(not(reifydb_single_threaded))]
	let hydrated = run_hydrate(service, ephemeral_subscription_id, identity, lease, rows_max).await;
	#[cfg(reifydb_single_threaded)]
	let hydrated = run_hydrate_sync(service, ephemeral_subscription_id, identity, lease, rows_max);

	let (version, batches, total): (CommitVersion, Vec<StagedBatch>, Duration) = match hydrated {
		Ok(t) => t,
		Err(err) => {
			abort_warming(ctx.engine(), registry, ephemeral_subscription_id).await?;
			return Ok(Err(EphemeralSubscriptionHydrateError {
				rql: rql.to_string(),
				rows_max,
				kind: EphemeralSubscriptionHydrateErrorKind::Failed(err),
			}));
		}
	};

	if !batches.is_empty() {
		let row_count: usize = batches.iter().map(|(_, _, rows)| rows.len()).sum();
		debug!(
			ephemeral_subscription_id = ephemeral_subscription_id.0,
			version = version.0,
			total_us = total.microseconds().unwrap_or(0),
			row_count = row_count,
			"hydrate completed"
		);
		let frames: Vec<Frame> = batches
			.into_iter()
			.map(|(op, layout, rows)| Ok(Frame::new(&layout, rows)?.with_op(op)))
			.collect::<Result<_, ValueError>>()?;
		match sink.send_change(format, vec![(ephemeral_subscription_id, frames)]) {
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
			rql: rql.to_string(),
			rows_max,
			kind: EphemeralSubscriptionHydrateErrorKind::Backpressure,
		}),
	})
}

struct EphemeralSubscriptionHydrateError {
	rql: String,
	rows_max: HydrationRows,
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
					rql: self.rql,
					rows_max: self.rows_max,
				}
			}
			EphemeralSubscriptionHydrateErrorKind::Backpressure => {
				EphemeralSubscribeError::HydrationBackpressure
			}
		}
	}
}
