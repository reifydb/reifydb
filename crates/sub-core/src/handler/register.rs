// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_engine::engine::StandardEngine;
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows},
};
use tracing::warn;

#[cfg(not(reifydb_single_threaded))]
use crate::cleanup::cleanup_ephemeral_subscription;
#[cfg(reifydb_single_threaded)]
use crate::cleanup::cleanup_ephemeral_subscription_sync;
use crate::{
	handler::{AckParts, EphemeralSubscribeError, LocalHydration, ResolvedEphemeralSubscription},
	host::EphemeralSubscribeContext,
	registry::{ConnectionId, EphemeralSubscriptionRegistry},
	remote::RemoteEphemeralSubscription,
	wire_sink::{EphemeralSubscribedEntry, WireSink},
};

#[inline]
pub(crate) fn compute_effective_rows_max(
	local_hydrations: &[LocalHydration],
	server_cap: HydrationRows,
) -> HashMap<EphemeralSubscriptionId, HydrationRows> {
	let mut effective_rows_max: HashMap<EphemeralSubscriptionId, HydrationRows> = HashMap::new();
	for (sub_id, _, hydration, _) in local_hydrations {
		let rows_max = match hydration.rows_max {
			Some(n) if n > server_cap => {
				warn!(
					"clamping hydration.max_rows from {} to server cap {}",
					n.rows(),
					server_cap.rows()
				);
				server_cap
			}
			Some(n) => n,
			None => server_cap,
		};
		effective_rows_max.insert(*sub_id, rows_max);
	}
	effective_rows_max
}

#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) fn register_local_ephemeral_subscriptions<S: WireSink>(
	ctx: &EphemeralSubscribeContext,
	connection_id: ConnectionId,
	sink: &S,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	format: S::Format,
	local_hydrations: &[LocalHydration],
	ephemeral_subscription_lingers: &HashMap<EphemeralSubscriptionId, Duration>,
	effective_rows_max: &HashMap<EphemeralSubscriptionId, HydrationRows>,
	server_cap: HydrationRows,
) {
	for (ephemeral_subscription_id, _, hydration, throttle) in local_hydrations {
		let warming_cap = hydration.enabled.then(|| {
			effective_rows_max.get(ephemeral_subscription_id).unwrap_or(&server_cap).rows() as usize
		});
		registry.ephemeral_subscribe(
			*ephemeral_subscription_id,
			connection_id,
			sink.clone(),
			format,
			warming_cap,
			ctx.clamp_throttle(*throttle),
			ephemeral_subscription_lingers
				.get(ephemeral_subscription_id)
				.copied()
				.unwrap_or(Duration::zero()),
		);
	}
}

#[inline]
pub(crate) fn register_remotes_and_ack<S: WireSink, E>(
	connection_id: ConnectionId,
	sink: &S,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	format: S::Format,
	resolved: Vec<ResolvedEphemeralSubscription>,
) -> Result<AckParts, EphemeralSubscribeError<E>> {
	let mut remote_ephemeral_subscriptions: Vec<(EphemeralSubscriptionId, RemoteEphemeralSubscription)> =
		Vec::new();
	let mut ephemeral_subscriptions: Vec<EphemeralSubscribedEntry> = Vec::with_capacity(resolved.len());
	for subscription in resolved {
		ephemeral_subscriptions.push(EphemeralSubscribedEntry {
			index: subscription.index(),
			ephemeral_subscription_id: subscription.ephemeral_subscription_id(),
		});
		if let ResolvedEphemeralSubscription::Remote {
			ephemeral_subscription_id,
			remote_sub,
			..
		} = subscription
		{
			registry.ephemeral_subscribe_remote(
				ephemeral_subscription_id,
				connection_id,
				sink.clone(),
				format,
			);
			remote_ephemeral_subscriptions.push((ephemeral_subscription_id, *remote_sub));
		}
	}

	if !matches!(sink.send_ephemeral_subscribed(&ephemeral_subscriptions), DeliveryResult::Delivered) {
		for entry in &ephemeral_subscriptions {
			registry.ephemeral_unsubscribe(entry.ephemeral_subscription_id);
		}
		return Err(EphemeralSubscribeError::LeaseFailed {
			code: "STREAM_CLOSED",
			message: "Client stream closed before Subscribed could be delivered".to_string(),
		});
	}

	Ok((ephemeral_subscriptions, remote_ephemeral_subscriptions))
}

#[inline]
pub(crate) fn unregister_all<S: WireSink>(
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	ephemeral_subscription_ids: &[EphemeralSubscriptionId],
) {
	for ephemeral_subscription_id in ephemeral_subscription_ids {
		registry.ephemeral_unsubscribe(*ephemeral_subscription_id);
	}
}

pub(crate) async fn rollback_resolved(
	engine: &StandardEngine,
	resolved: &[ResolvedEphemeralSubscription],
) -> Result<(), ValueError> {
	for subscription in resolved {
		if let ResolvedEphemeralSubscription::Local {
			ephemeral_subscription_id,
			..
		} = subscription
		{
			#[cfg(not(reifydb_single_threaded))]
			cleanup_ephemeral_subscription(engine, *ephemeral_subscription_id).await?;
			#[cfg(reifydb_single_threaded)]
			cleanup_ephemeral_subscription_sync(engine, *ephemeral_subscription_id)?;
		}
	}
	Ok(())
}

pub(crate) async fn rollback_local_ephemeral_subscriptions(
	engine: &StandardEngine,
	local_hydrations: &[LocalHydration],
) -> Result<(), ValueError> {
	for (ephemeral_subscription_id, _, _, _) in local_hydrations {
		#[cfg(not(reifydb_single_threaded))]
		cleanup_ephemeral_subscription(engine, *ephemeral_subscription_id).await?;
		#[cfg(reifydb_single_threaded)]
		cleanup_ephemeral_subscription_sync(engine, *ephemeral_subscription_id)?;
	}
	Ok(())
}

pub(crate) async fn abort_warming<S: WireSink>(
	engine: &StandardEngine,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	ephemeral_subscription_id: EphemeralSubscriptionId,
) -> Result<(), ValueError> {
	registry.ephemeral_unsubscribe(ephemeral_subscription_id);

	#[cfg(not(reifydb_single_threaded))]
	cleanup_ephemeral_subscription(engine, ephemeral_subscription_id).await?;
	#[cfg(reifydb_single_threaded)]
	cleanup_ephemeral_subscription_sync(engine, ephemeral_subscription_id)?;
	Ok(())
}
