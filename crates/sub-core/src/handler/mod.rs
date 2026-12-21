// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_engine::{
	engine::StandardEngine,
	ephemeral_subscription::{EphemeralSubscriptionServiceRef, HydrateError},
};
use reifydb_model::interface::catalog::{
	ephemeral_subscription::{EphemeralSubscribeOptions, HydrationConfig},
	id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	params::Params,
	reifydb_assertions,
	value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows, identity::IdentityId},
};
use tokio::{sync::watch::Receiver as WatchReceiver, task::JoinHandle};
use tracing::debug;

#[cfg(not(reifydb_single_threaded))]
use crate::cleanup::cleanup_ephemeral_subscription;
#[cfg(reifydb_single_threaded)]
use crate::cleanup::cleanup_ephemeral_subscription_sync;
use crate::{
	create::{CreateEphemeralSubscriptionResult, create_ephemeral_subscription},
	errors::CreateEphemeralSubscriptionError,
	handler::{
		hydrate::hydrate_locals,
		register::{
			compute_effective_rows_max, register_local_ephemeral_subscriptions, register_remotes_and_ack,
			rollback_local_ephemeral_subscriptions, rollback_resolved,
		},
		remote::{connect_remote_ephemeral_subscription, spawn_remote_proxies},
	},
	host::{EphemeralSubscribeContext, EphemeralSubscribeHost},
	registry::{ConnectionId, EphemeralSubscriptionRegistry},
	remote::RemoteEphemeralSubscription,
	wire_sink::{EphemeralSubscribedEntry, WireSink},
};

mod hydrate;
mod register;
mod remote;

pub struct EphemeralSubscribeAck {
	pub ephemeral_subscriptions: Vec<EphemeralSubscribedEntry>,
	pub remote_handles: Vec<(EphemeralSubscriptionId, JoinHandle<()>)>,
}

pub struct EphemeralSubscribeHydration {
	identity: IdentityId,
	ephemeral_subscription_ids: Vec<EphemeralSubscriptionId>,
	local_hydrations: Vec<LocalHydration>,
	effective_rows_max: HashMap<EphemeralSubscriptionId, HydrationRows>,
	server_cap: HydrationRows,
}

#[derive(Debug)]
pub enum EphemeralSubscribeError<E> {
	Empty,
	Create {
		index: usize,
		error: CreateEphemeralSubscriptionError<E>,
	},
	RemoteConnect {
		index: usize,
		message: String,
	},
	RemoteRejected {
		index: usize,
		diagnostic: Box<Diagnostic>,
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

impl<E> EphemeralSubscribeError<E> {
	pub fn index(&self) -> Option<usize> {
		match self {
			EphemeralSubscribeError::Create {
				index,
				..
			}
			| EphemeralSubscribeError::RemoteConnect {
				index,
				..
			}
			| EphemeralSubscribeError::RemoteRejected {
				index,
				..
			}
			| EphemeralSubscribeError::HydrationFailed {
				index,
				..
			} => Some(*index),
			EphemeralSubscribeError::Empty
			| EphemeralSubscribeError::LeaseFailed {
				..
			}
			| EphemeralSubscribeError::HydrationBackpressure
			| EphemeralSubscribeError::HydrationServiceUnavailable(_) => None,
		}
	}
}

enum ResolvedEphemeralSubscription {
	Local {
		index: usize,
		ephemeral_subscription_id: EphemeralSubscriptionId,
	},
	Remote {
		index: usize,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		remote_sub: Box<RemoteEphemeralSubscription>,
	},
}

impl ResolvedEphemeralSubscription {
	fn index(&self) -> usize {
		match self {
			ResolvedEphemeralSubscription::Local {
				index,
				..
			}
			| ResolvedEphemeralSubscription::Remote {
				index,
				..
			} => *index,
		}
	}

	fn ephemeral_subscription_id(&self) -> EphemeralSubscriptionId {
		match self {
			ResolvedEphemeralSubscription::Local {
				ephemeral_subscription_id,
				..
			}
			| ResolvedEphemeralSubscription::Remote {
				ephemeral_subscription_id,
				..
			} => *ephemeral_subscription_id,
		}
	}
}

#[allow(clippy::too_many_arguments)]
pub async fn handle_ephemeral_subscribe<S: WireSink, H: EphemeralSubscribeHost>(
	host: &H,
	connection_id: ConnectionId,
	identity: IdentityId,
	queries: &[(String, Params, EphemeralSubscribeOptions)],
	sink: S,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	format: S::Format,
	shutdown: WatchReceiver<bool>,
) -> Result<Result<EphemeralSubscribeAck, EphemeralSubscribeError<H::Error>>, ValueError> {
	let (ack, hydration) = match register_ephemeral_subscribe(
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
	if let Err(e) = hydrate_ephemeral_subscribe(host.context(), &sink, registry, format, hydration).await? {
		for (_, handle) in ack.remote_handles {
			handle.abort();
		}
		return Ok(Err(e));
	}
	Ok(Ok(ack))
}

#[allow(clippy::too_many_arguments)]
pub async fn register_ephemeral_subscribe<S: WireSink, H: EphemeralSubscribeHost>(
	host: &H,
	connection_id: ConnectionId,
	identity: IdentityId,
	queries: &[(String, Params, EphemeralSubscribeOptions)],
	sink: S,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	format: S::Format,
	shutdown: WatchReceiver<bool>,
) -> Result<Result<(EphemeralSubscribeAck, EphemeralSubscribeHydration), EphemeralSubscribeError<H::Error>>, ValueError>
{
	if queries.is_empty() {
		return Ok(Err(EphemeralSubscribeError::Empty));
	}

	let ctx = host.context();
	let (resolved, local_hydrations, ephemeral_subscription_lingers) =
		match resolve_ephemeral_subscriptions::<S, H>(host, identity, queries, format).await? {
			Ok(resolved) => resolved,
			Err(e) => return Ok(Err(e)),
		};
	let ephemeral_subscription_ids: Vec<EphemeralSubscriptionId> =
		resolved.iter().map(ResolvedEphemeralSubscription::ephemeral_subscription_id).collect();

	let server_cap = ctx.hydration_rows_max();
	let effective_rows_max = compute_effective_rows_max(&local_hydrations, server_cap);
	register_local_ephemeral_subscriptions(
		ctx,
		connection_id,
		&sink,
		registry,
		format,
		&local_hydrations,
		&ephemeral_subscription_lingers,
		&effective_rows_max,
		server_cap,
	);

	let (ephemeral_subscriptions, remote_ephemeral_subscriptions) =
		match register_remotes_and_ack(connection_id, &sink, registry, format, resolved) {
			Ok(parts) => parts,
			Err(e) => {
				rollback_local_ephemeral_subscriptions(ctx.engine(), &local_hydrations).await?;
				return Ok(Err(e));
			}
		};

	let remote_handles = spawn_remote_proxies(registry, remote_ephemeral_subscriptions, &shutdown);

	debug!("Connection {} subscribed {} queries in one call", connection_id, ephemeral_subscriptions.len());

	Ok(Ok((
		EphemeralSubscribeAck {
			ephemeral_subscriptions,
			remote_handles,
		},
		EphemeralSubscribeHydration {
			identity,
			ephemeral_subscription_ids,
			local_hydrations,
			effective_rows_max,
			server_cap,
		},
	)))
}

pub async fn hydrate_ephemeral_subscribe<S: WireSink, E>(
	ctx: &EphemeralSubscribeContext,
	sink: &S,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	format: S::Format,
	hydration: EphemeralSubscribeHydration,
) -> Result<Result<(), EphemeralSubscribeError<E>>, ValueError> {
	hydrate_locals(
		ctx,
		hydration.identity,
		sink,
		registry,
		format,
		&hydration.ephemeral_subscription_ids,
		&hydration.local_hydrations,
		&hydration.effective_rows_max,
		hydration.server_cap,
	)
	.await
}

type LocalHydration = (EphemeralSubscriptionId, String, HydrationConfig, Option<Duration>);
type Resolved = (Vec<ResolvedEphemeralSubscription>, Vec<LocalHydration>, HashMap<EphemeralSubscriptionId, Duration>);
type AckParts = (Vec<EphemeralSubscribedEntry>, Vec<(EphemeralSubscriptionId, RemoteEphemeralSubscription)>);

#[inline]
async fn resolve_ephemeral_subscriptions<S: WireSink, H: EphemeralSubscribeHost>(
	host: &H,
	identity: IdentityId,
	queries: &[(String, Params, EphemeralSubscribeOptions)],
	format: S::Format,
) -> Result<Result<Resolved, EphemeralSubscribeError<H::Error>>, ValueError> {
	let ctx = host.context();
	let mut resolved: Vec<ResolvedEphemeralSubscription> = Vec::with_capacity(queries.len());
	let mut local_hydrations: Vec<LocalHydration> = Vec::new();
	let mut ephemeral_subscription_lingers: HashMap<EphemeralSubscriptionId, Duration> = HashMap::new();

	for (index, (query, params, options)) in queries.iter().enumerate() {
		match create_ephemeral_subscription(host, identity, query, params.clone(), options.clone()).await {
			Ok(CreateEphemeralSubscriptionResult::Local {
				id: ephemeral_subscription_id,
				hydration,
				throttle,
				linger,
			}) => {
				ephemeral_subscription_lingers
					.insert(ephemeral_subscription_id, ctx.clamp_linger(linger));
				local_hydrations.push((ephemeral_subscription_id, query.clone(), hydration, throttle));
				resolved.push(ResolvedEphemeralSubscription::Local {
					index,
					ephemeral_subscription_id,
				});
			}
			Ok(CreateEphemeralSubscriptionResult::Remote {
				address,
				body,
				map,
				token: ns_token,
				hydration,
				throttle,
				linger,
			}) => {
				let service = ctx.engine().ioc().resolve::<EphemeralSubscriptionServiceRef>()?;
				let remote_sub = match connect_remote_ephemeral_subscription::<S, H::Error>(
					index, address, body, map, query, ns_token, hydration, throttle, linger, format,
				)
				.await
				{
					Ok(connected) => connected,
					Err(e) => {
						rollback_resolved(ctx.engine(), &resolved).await?;
						return Ok(Err(e));
					}
				};
				resolved.push(ResolvedEphemeralSubscription::Remote {
					index,
					ephemeral_subscription_id: service.next_id(),
					remote_sub: Box::new(remote_sub),
				});
			}
			Err(e) => {
				rollback_resolved(ctx.engine(), &resolved).await?;
				return Ok(Err(EphemeralSubscribeError::Create {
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

	Ok(Ok((resolved, local_hydrations, ephemeral_subscription_lingers)))
}

pub async fn handle_ephemeral_unsubscribe<S: WireSink>(
	engine: &StandardEngine,
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	connection_id: ConnectionId,
	ephemeral_subscription_ids: &[EphemeralSubscriptionId],
) -> Result<Vec<EphemeralSubscriptionId>, ValueError> {
	let removed = registry.ephemeral_unsubscribe_owned(connection_id, ephemeral_subscription_ids);
	for ephemeral_subscription_id in &removed {
		#[cfg(not(reifydb_single_threaded))]
		cleanup_ephemeral_subscription(engine, *ephemeral_subscription_id).await?;
		#[cfg(reifydb_single_threaded)]
		cleanup_ephemeral_subscription_sync(engine, *ephemeral_subscription_id)?;
	}
	Ok(removed)
}

#[cfg(all(test, not(reifydb_single_threaded)))]
mod tests;
