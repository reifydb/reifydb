// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_core::interface::catalog::id::subscription::SubscriptionId;
use reifydb_engine::engine::StandardEngine;
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, subscription::hydration_rows::HydrationRows},
};
use tracing::warn;

#[cfg(not(reifydb_single_threaded))]
use crate::cleanup::cleanup_subscription;
#[cfg(reifydb_single_threaded)]
use crate::cleanup::cleanup_subscription_sync;
use crate::{
	handler::{AckParts, LocalHydration, ResolvedSubscription, SubscribeError},
	host::SubscribeContext,
	registry::{ConnectionId, SubscriptionRegistry},
	remote::RemoteSubscription,
	wire_sink::{SubscribedEntry, WireSink},
};

#[inline]
pub(crate) fn compute_effective_rows_max(
	local_hydrations: &[LocalHydration],
	server_cap: HydrationRows,
) -> HashMap<SubscriptionId, HydrationRows> {
	let mut effective_rows_max: HashMap<SubscriptionId, HydrationRows> = HashMap::new();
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
pub(crate) fn register_local_subscriptions<S: WireSink>(
	ctx: &SubscribeContext,
	connection_id: ConnectionId,
	sink: &S,
	registry: &Arc<SubscriptionRegistry<S>>,
	format: S::Format,
	local_hydrations: &[LocalHydration],
	subscription_lingers: &HashMap<SubscriptionId, Duration>,
	effective_rows_max: &HashMap<SubscriptionId, HydrationRows>,
	server_cap: HydrationRows,
) {
	for (subscription_id, _, hydration, throttle) in local_hydrations {
		let warming_cap = hydration
			.enabled
			.then(|| effective_rows_max.get(subscription_id).unwrap_or(&server_cap).rows() as usize);
		registry.subscribe(
			*subscription_id,
			connection_id,
			sink.clone(),
			format,
			warming_cap,
			ctx.clamp_throttle(*throttle),
			subscription_lingers.get(subscription_id).copied().unwrap_or(Duration::zero()),
		);
	}
}

#[inline]
pub(crate) fn register_remotes_and_ack<S: WireSink, E>(
	connection_id: ConnectionId,
	sink: &S,
	registry: &Arc<SubscriptionRegistry<S>>,
	format: S::Format,
	resolved: Vec<ResolvedSubscription>,
) -> Result<AckParts, SubscribeError<E>> {
	let mut remote_subscriptions: Vec<(SubscriptionId, RemoteSubscription)> = Vec::new();
	let mut subscriptions: Vec<SubscribedEntry> = Vec::with_capacity(resolved.len());
	for subscription in resolved {
		subscriptions.push(SubscribedEntry {
			index: subscription.index(),
			subscription_id: subscription.subscription_id(),
		});
		if let ResolvedSubscription::Remote {
			subscription_id,
			remote_sub,
			..
		} = subscription
		{
			registry.subscribe_remote(subscription_id, connection_id, sink.clone(), format);
			remote_subscriptions.push((subscription_id, *remote_sub));
		}
	}

	if !matches!(sink.send_subscribed(&subscriptions), DeliveryResult::Delivered) {
		for entry in &subscriptions {
			registry.unsubscribe(entry.subscription_id);
		}
		return Err(SubscribeError::LeaseFailed {
			code: "STREAM_CLOSED",
			message: "Client stream closed before Subscribed could be delivered".to_string(),
		});
	}

	Ok((subscriptions, remote_subscriptions))
}

#[inline]
pub(crate) fn unregister_all<S: WireSink>(
	registry: &Arc<SubscriptionRegistry<S>>,
	subscription_ids: &[SubscriptionId],
) {
	for subscription_id in subscription_ids {
		registry.unsubscribe(*subscription_id);
	}
}

pub(crate) async fn rollback_resolved(
	engine: &StandardEngine,
	resolved: &[ResolvedSubscription],
) -> Result<(), ValueError> {
	for subscription in resolved {
		if let ResolvedSubscription::Local {
			subscription_id,
			..
		} = subscription
		{
			#[cfg(not(reifydb_single_threaded))]
			cleanup_subscription(engine, *subscription_id).await?;
			#[cfg(reifydb_single_threaded)]
			cleanup_subscription_sync(engine, *subscription_id)?;
		}
	}
	Ok(())
}

pub(crate) async fn rollback_local_subscriptions(
	engine: &StandardEngine,
	local_hydrations: &[LocalHydration],
) -> Result<(), ValueError> {
	for (subscription_id, _, _, _) in local_hydrations {
		#[cfg(not(reifydb_single_threaded))]
		cleanup_subscription(engine, *subscription_id).await?;
		#[cfg(reifydb_single_threaded)]
		cleanup_subscription_sync(engine, *subscription_id)?;
	}
	Ok(())
}

pub(crate) async fn abort_warming<S: WireSink>(
	engine: &StandardEngine,
	registry: &Arc<SubscriptionRegistry<S>>,
	subscription_id: SubscriptionId,
) -> Result<(), ValueError> {
	registry.unsubscribe(subscription_id);

	#[cfg(not(reifydb_single_threaded))]
	cleanup_subscription(engine, subscription_id).await?;
	#[cfg(reifydb_single_threaded)]
	cleanup_subscription_sync(engine, subscription_id)?;
	Ok(())
}
