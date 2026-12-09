// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_core::{
	common::CommitVersion,
	interface::{catalog::id::subscription::SubscriptionId, change::StagedBatch},
};
use reifydb_engine::subscription::{HydrateError, SubscriptionServiceRef, acquire_hand_off_lease};
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_transaction::multi::lease::VersionLeaseGuard;
use reifydb_value::{
	error::ValueError,
	value::{
		duration::Duration, frame::frame::Frame, identity::IdentityId,
		subscription::hydration_rows::HydrationRows,
	},
};
use tracing::debug;

#[cfg(not(reifydb_single_threaded))]
use crate::{cleanup::cleanup_subscription, hydrate::run_hydrate};
#[cfg(reifydb_single_threaded)]
use crate::{cleanup::cleanup_subscription_sync, hydrate::run_hydrate_sync};
use crate::{
	handler::{
		LocalHydration, SubscribeError,
		register::{abort_warming, rollback_local_subscriptions, unregister_all},
	},
	host::SubscribeContext,
	registry::{PromoteResult, SubscriptionRegistry},
	wire_sink::{ChangeDelivery, WireSink},
};

#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn hydrate_locals<S: WireSink, E>(
	ctx: &SubscribeContext,
	identity: IdentityId,
	sink: &S,
	registry: &Arc<SubscriptionRegistry<S>>,
	format: S::Format,
	subscription_ids: &[SubscriptionId],
	local_hydrations: &[LocalHydration],
	effective_rows_max: &HashMap<SubscriptionId, HydrationRows>,
	server_cap: HydrationRows,
) -> Result<Result<(), SubscribeError<E>>, ValueError> {
	let hydrating: Vec<SubscriptionId> =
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
				unregister_all(registry, subscription_ids);
				rollback_local_subscriptions(ctx.engine(), local_hydrations).await?;
				return Ok(Err(SubscribeError::LeaseFailed {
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
			if let Err(err) = run_subscription_hydrate(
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
				unregister_all(registry, subscription_ids);
				rollback_local_subscriptions(ctx.engine(), local_hydrations).await?;
				let index = subscription_ids
					.iter()
					.position(|id| id == sub_id)
					.expect("every local hydration belongs to a subscription of this call");
				return Ok(Err(err.into_subscribe_error(index)));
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
async fn run_subscription_hydrate<S: WireSink>(
	ctx: &SubscribeContext,
	registry: &Arc<SubscriptionRegistry<S>>,
	sink: &S,
	subscription_id: SubscriptionId,
	rql: &str,
	identity: IdentityId,
	lease: VersionLeaseGuard,
	rows_max: HydrationRows,
	format: S::Format,
) -> Result<Result<(), SubscriptionHydrateError>, ValueError> {
	let service: SubscriptionServiceRef = match ctx.engine().services().ioc.resolve() {
		Ok(s) => s,
		Err(e) => {
			abort_warming(ctx.engine(), registry, subscription_id).await?;
			return Ok(Err(SubscriptionHydrateError {
				rql: rql.to_string(),
				rows_max,
				kind: SubscriptionHydrateErrorKind::ServiceUnavailable(e.to_string()),
			}));
		}
	};

	#[cfg(not(reifydb_single_threaded))]
	let hydrated = run_hydrate(service, subscription_id, identity, lease, rows_max).await;
	#[cfg(reifydb_single_threaded)]
	let hydrated = run_hydrate_sync(service, subscription_id, identity, lease, rows_max);

	let (version, batches, total): (CommitVersion, Vec<StagedBatch>, Duration) = match hydrated {
		Ok(t) => t,
		Err(err) => {
			abort_warming(ctx.engine(), registry, subscription_id).await?;
			return Ok(Err(SubscriptionHydrateError {
				rql: rql.to_string(),
				rows_max,
				kind: SubscriptionHydrateErrorKind::Failed(err),
			}));
		}
	};

	if !batches.is_empty() {
		let row_count: usize = batches.iter().map(|(_, _, rows)| rows.len()).sum();
		debug!(
			subscription_id = subscription_id.0,
			version = version.0,
			total_us = total.microseconds().unwrap_or(0),
			row_count = row_count,
			"hydrate completed"
		);
		let frames: Vec<Frame> = batches
			.into_iter()
			.map(|(op, layout, rows)| Ok(Frame::from(collect_batch(&layout, &rows)?).with_op(op)))
			.collect::<Result<_, ValueError>>()?;
		match sink.send_change(format, vec![(subscription_id, frames)]) {
			ChangeDelivery::Delivered {
				failed,
			} if failed.contains(&subscription_id) => {
				registry.close(subscription_id);
				#[cfg(not(reifydb_single_threaded))]
				cleanup_subscription(ctx.engine(), subscription_id).await?;
				#[cfg(reifydb_single_threaded)]
				cleanup_subscription_sync(ctx.engine(), subscription_id)?;
				return Ok(Ok(()));
			}
			ChangeDelivery::Delivered {
				..
			}
			| ChangeDelivery::Disconnected => {}
		}
	}

	Ok(match registry.promote_to_live(subscription_id) {
		PromoteResult::Promoted(_) | PromoteResult::NotWarming | PromoteResult::NotFound => Ok(()),
		PromoteResult::Overflowed => Err(SubscriptionHydrateError {
			rql: rql.to_string(),
			rows_max,
			kind: SubscriptionHydrateErrorKind::Backpressure,
		}),
	})
}

struct SubscriptionHydrateError {
	rql: String,
	rows_max: HydrationRows,
	kind: SubscriptionHydrateErrorKind,
}

enum SubscriptionHydrateErrorKind {
	ServiceUnavailable(String),
	Failed(HydrateError),
	Backpressure,
}

impl SubscriptionHydrateError {
	fn into_subscribe_error<E>(self, index: usize) -> SubscribeError<E> {
		match self.kind {
			SubscriptionHydrateErrorKind::ServiceUnavailable(msg) => {
				SubscribeError::HydrationServiceUnavailable(msg)
			}
			SubscriptionHydrateErrorKind::Failed(err) => SubscribeError::HydrationFailed {
				index,
				error: err,
				rql: self.rql,
				rows_max: self.rows_max,
			},
			SubscriptionHydrateErrorKind::Backpressure => SubscribeError::HydrationBackpressure,
		}
	}
}
