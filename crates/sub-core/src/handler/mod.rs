// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_core::interface::catalog::{
	id::subscription::SubscriptionId,
	subscription::{HydrationConfig, SubscribeOptions},
};
use reifydb_engine::{engine::StandardEngine, subscription::HydrateError};
use reifydb_value::{
	error::ValueError,
	params::Params,
	reifydb_assertions,
	value::{duration::Duration, identity::IdentityId, subscription::hydration_rows::HydrationRows},
};
use tokio::{sync::watch::Receiver as WatchReceiver, task::JoinHandle};
use tracing::debug;

#[cfg(not(reifydb_single_threaded))]
use crate::cleanup::cleanup_subscription;
#[cfg(reifydb_single_threaded)]
use crate::cleanup::cleanup_subscription_sync;
use crate::{
	create::{CreateSubscriptionResult, create_subscription},
	errors::CreateSubscriptionError,
	handler::{
		hydrate::hydrate_locals,
		register::{
			compute_effective_rows_max, register_local_subscriptions, register_remotes_and_ack,
			rollback_local_subscriptions, rollback_resolved,
		},
		remote::{connect_remote_subscription, spawn_remote_proxies},
	},
	host::{SubscribeContext, SubscribeHost},
	registry::{ConnectionId, SubscriptionRegistry},
	remote::RemoteSubscription,
	wire_sink::{SubscribedEntry, WireSink},
};

mod hydrate;
mod register;
mod remote;

pub struct SubscribeAck {
	pub subscriptions: Vec<SubscribedEntry>,
	pub remote_handles: Vec<(SubscriptionId, JoinHandle<()>)>,
}

pub struct SubscribeHydration {
	identity: IdentityId,
	subscription_ids: Vec<SubscriptionId>,
	local_hydrations: Vec<LocalHydration>,
	effective_rows_max: HashMap<SubscriptionId, HydrationRows>,
	server_cap: HydrationRows,
}

#[derive(Debug)]
pub enum SubscribeError<E> {
	Empty,
	Create {
		index: usize,
		error: CreateSubscriptionError<E>,
	},
	RemoteConnect {
		index: usize,
		message: String,
	},
	InvalidRemoteId {
		index: usize,
	},
	LeaseFailed {
		code: &'static str,
		message: String,
	},
	HydrationBackpressure,
	HydrationFailed {
		index: usize,
		error: HydrateError,
		rql: String,
		rows_max: HydrationRows,
	},
	HydrationServiceUnavailable(String),
}

impl<E> SubscribeError<E> {
	pub fn index(&self) -> Option<usize> {
		match self {
			SubscribeError::Create {
				index,
				..
			}
			| SubscribeError::RemoteConnect {
				index,
				..
			}
			| SubscribeError::InvalidRemoteId {
				index,
			}
			| SubscribeError::HydrationFailed {
				index,
				..
			} => Some(*index),
			SubscribeError::Empty
			| SubscribeError::LeaseFailed {
				..
			}
			| SubscribeError::HydrationBackpressure
			| SubscribeError::HydrationServiceUnavailable(_) => None,
		}
	}
}

enum ResolvedSubscription {
	Local {
		index: usize,
		subscription_id: SubscriptionId,
	},
	Remote {
		index: usize,
		subscription_id: SubscriptionId,
		remote_sub: Box<RemoteSubscription>,
	},
}

impl ResolvedSubscription {
	fn index(&self) -> usize {
		match self {
			ResolvedSubscription::Local {
				index,
				..
			}
			| ResolvedSubscription::Remote {
				index,
				..
			} => *index,
		}
	}

	fn subscription_id(&self) -> SubscriptionId {
		match self {
			ResolvedSubscription::Local {
				subscription_id,
				..
			}
			| ResolvedSubscription::Remote {
				subscription_id,
				..
			} => *subscription_id,
		}
	}
}

#[allow(clippy::too_many_arguments)]
pub async fn handle_subscribe<S: WireSink, H: SubscribeHost>(
	host: &H,
	connection_id: ConnectionId,
	identity: IdentityId,
	queries: &[(String, Params, SubscribeOptions)],
	sink: S,
	registry: &Arc<SubscriptionRegistry<S>>,
	format: S::Format,
	shutdown: WatchReceiver<bool>,
) -> Result<Result<SubscribeAck, SubscribeError<H::Error>>, ValueError> {
	let (ack, hydration) = match register_subscribe(
		host,
		connection_id,
		identity,
		queries,
		sink.clone(),
		registry,
		format,
		shutdown,
	)
	.await?
	{
		Ok(parts) => parts,
		Err(e) => return Ok(Err(e)),
	};
	if let Err(e) = hydrate_subscribe(host.context(), &sink, registry, format, hydration).await? {
		for (_, handle) in ack.remote_handles {
			handle.abort();
		}
		return Ok(Err(e));
	}
	Ok(Ok(ack))
}

#[allow(clippy::too_many_arguments)]
pub async fn register_subscribe<S: WireSink, H: SubscribeHost>(
	host: &H,
	connection_id: ConnectionId,
	identity: IdentityId,
	queries: &[(String, Params, SubscribeOptions)],
	sink: S,
	registry: &Arc<SubscriptionRegistry<S>>,
	format: S::Format,
	shutdown: WatchReceiver<bool>,
) -> Result<Result<(SubscribeAck, SubscribeHydration), SubscribeError<H::Error>>, ValueError> {
	if queries.is_empty() {
		return Ok(Err(SubscribeError::Empty));
	}

	let ctx = host.context();
	let (resolved, local_hydrations, subscription_lingers) =
		match resolve_subscriptions::<S, H>(host, identity, queries, format).await? {
			Ok(resolved) => resolved,
			Err(e) => return Ok(Err(e)),
		};
	let subscription_ids: Vec<SubscriptionId> =
		resolved.iter().map(ResolvedSubscription::subscription_id).collect();

	let server_cap = ctx.hydration_rows_max();
	let effective_rows_max = compute_effective_rows_max(&local_hydrations, server_cap);
	register_local_subscriptions(
		ctx,
		connection_id,
		&sink,
		registry,
		format,
		&local_hydrations,
		&subscription_lingers,
		&effective_rows_max,
		server_cap,
	);

	let (subscriptions, remote_subscriptions) =
		match register_remotes_and_ack(connection_id, &sink, registry, format, resolved) {
			Ok(parts) => parts,
			Err(e) => {
				rollback_local_subscriptions(ctx.engine(), &local_hydrations).await?;
				return Ok(Err(e));
			}
		};

	let remote_handles = spawn_remote_proxies(registry, remote_subscriptions, &shutdown);

	debug!("Connection {} subscribed {} queries in one call", connection_id, subscriptions.len());

	Ok(Ok((
		SubscribeAck {
			subscriptions,
			remote_handles,
		},
		SubscribeHydration {
			identity,
			subscription_ids,
			local_hydrations,
			effective_rows_max,
			server_cap,
		},
	)))
}

pub async fn hydrate_subscribe<S: WireSink, E>(
	ctx: &SubscribeContext,
	sink: &S,
	registry: &Arc<SubscriptionRegistry<S>>,
	format: S::Format,
	hydration: SubscribeHydration,
) -> Result<Result<(), SubscribeError<E>>, ValueError> {
	hydrate_locals(
		ctx,
		hydration.identity,
		sink,
		registry,
		format,
		&hydration.subscription_ids,
		&hydration.local_hydrations,
		&hydration.effective_rows_max,
		hydration.server_cap,
	)
	.await
}

type LocalHydration = (SubscriptionId, String, HydrationConfig, Option<Duration>);
type Resolved = (Vec<ResolvedSubscription>, Vec<LocalHydration>, HashMap<SubscriptionId, Duration>);
type AckParts = (Vec<SubscribedEntry>, Vec<(SubscriptionId, RemoteSubscription)>);

#[inline]
async fn resolve_subscriptions<S: WireSink, H: SubscribeHost>(
	host: &H,
	identity: IdentityId,
	queries: &[(String, Params, SubscribeOptions)],
	format: S::Format,
) -> Result<Result<Resolved, SubscribeError<H::Error>>, ValueError> {
	let ctx = host.context();
	let mut resolved: Vec<ResolvedSubscription> = Vec::with_capacity(queries.len());
	let mut local_hydrations: Vec<LocalHydration> = Vec::new();
	let mut subscription_lingers: HashMap<SubscriptionId, Duration> = HashMap::new();

	for (index, (query, params, options)) in queries.iter().enumerate() {
		match create_subscription(host, identity, query, params.clone(), options.clone()).await {
			Ok(CreateSubscriptionResult::Local {
				id: subscription_id,
				hydration,
				throttle,
				linger,
			}) => {
				subscription_lingers.insert(subscription_id, ctx.clamp_linger(linger));
				local_hydrations.push((subscription_id, query.clone(), hydration, throttle));
				resolved.push(ResolvedSubscription::Local {
					index,
					subscription_id,
				});
			}
			Ok(CreateSubscriptionResult::Remote {
				address,
				body,
				token: ns_token,
				hydration,
				throttle,
				linger,
			}) => {
				let (subscription_id, remote_sub) = match connect_remote_subscription::<S, H::Error>(
					index, address, body, ns_token, hydration, throttle, linger, format,
				)
				.await
				{
					Ok(connected) => connected,
					Err(e) => {
						rollback_resolved(ctx.engine(), &resolved).await?;
						return Ok(Err(e));
					}
				};
				resolved.push(ResolvedSubscription::Remote {
					index,
					subscription_id,
					remote_sub: Box::new(remote_sub),
				});
			}
			Err(e) => {
				rollback_resolved(ctx.engine(), &resolved).await?;
				return Ok(Err(SubscribeError::Create {
					index,
					error: e,
				}));
			}
		}
	}

	reifydb_assertions! {
		let resolved_len = resolved.len();
		let query_len = queries.len();
		assert!(
			resolved_len == query_len,
			"every query must resolve to exactly one subscription (resolved={resolved_len}, \
			 queries={query_len}); a count mismatch desyncs subscription indices from the \
			 Subscribed ack and misroutes change frames to the wrong subscription"
		);
	}

	Ok(Ok((resolved, local_hydrations, subscription_lingers)))
}

pub async fn handle_unsubscribe<S: WireSink>(
	engine: &StandardEngine,
	registry: &Arc<SubscriptionRegistry<S>>,
	connection_id: ConnectionId,
	subscription_ids: &[SubscriptionId],
) -> Result<Vec<SubscriptionId>, ValueError> {
	let removed = registry.unsubscribe_owned(connection_id, subscription_ids);
	for subscription_id in &removed {
		#[cfg(not(reifydb_single_threaded))]
		cleanup_subscription(engine, *subscription_id).await?;
		#[cfg(reifydb_single_threaded)]
		cleanup_subscription_sync(engine, *subscription_id)?;
	}
	Ok(removed)
}

#[cfg(all(test, not(reifydb_single_threaded)))]
mod tests;
