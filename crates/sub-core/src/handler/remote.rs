// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

#[cfg(not(reifydb_single_threaded))]
use reifydb_client::{
	HydrationConfig as ClientHydrationConfig, Linger as ClientLinger,
	SubscriptionConfig as ClientSubscriptionConfig, Throttle as ClientThrottle,
};
use reifydb_core::interface::catalog::{id::subscription::SubscriptionId, subscription::HydrationConfig};
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::error::ValueError;
#[cfg(reifydb_single_threaded)]
use reifydb_value::reifydb_assertions;
use reifydb_value::value::duration::Duration;
#[cfg(not(reifydb_single_threaded))]
use tokio::spawn;
use tokio::{sync::watch::Receiver as WatchReceiver, task::JoinHandle};

#[cfg(not(reifydb_single_threaded))]
use crate::remote::{connect_remote, proxy_remote_to_sink};
use crate::{handler::SubscribeError, registry::SubscriptionRegistry, remote::RemoteSubscription, wire_sink::WireSink};

#[cfg(reifydb_single_threaded)]
#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn connect_remote_subscription<S: WireSink, E>(
	index: usize,
	_address: String,
	_body: String,
	_ns_token: Option<String>,
	_hydration: HydrationConfig,
	_throttle: Option<Duration>,
	_linger: Option<Duration>,
	_format: S::Format,
) -> Result<(SubscriptionId, RemoteSubscription), SubscribeError<E>> {
	Err(SubscribeError::RemoteConnect {
		index,
		message: "Remote subscriptions require a threaded runtime".to_string(),
	})
}

#[cfg(not(reifydb_single_threaded))]
#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn connect_remote_subscription<S: WireSink, E>(
	index: usize,
	address: String,
	body: String,
	ns_token: Option<String>,
	hydration: HydrationConfig,
	throttle: Option<Duration>,
	linger: Option<Duration>,
	format: S::Format,
) -> Result<(SubscriptionId, RemoteSubscription), SubscribeError<E>> {
	let client_format = S::client_wire_format(format);
	let config = ClientSubscriptionConfig {
		hydration: ClientHydrationConfig {
			enabled: hydration.enabled,
			max_rows: hydration.max_rows,
		},
		throttle: throttle.map(ClientThrottle::new),
		linger: linger.map(ClientLinger::new),
	};
	let remote_sub =
		connect_remote(&address, &body, config, ns_token.as_deref(), client_format).await.map_err(|e| {
			SubscribeError::RemoteConnect {
				index,
				message: e.to_string(),
			}
		})?;
	let remote_id = remote_sub.subscription_id().to_string();
	let subscription_id =
		SubscriptionId(remote_id.parse::<u64>().map_err(|_| SubscribeError::InvalidRemoteId {
			index,
		})?);
	Ok((subscription_id, remote_sub))
}

#[cfg(reifydb_single_threaded)]
#[inline]
pub(crate) fn spawn_remote_proxies<S: WireSink>(
	_registry: &Arc<SubscriptionRegistry<S>>,
	remote_subscriptions: Vec<(SubscriptionId, RemoteSubscription)>,
	_shutdown: &WatchReceiver<bool>,
) -> Vec<(SubscriptionId, JoinHandle<()>)> {
	reifydb_assertions! {
		let taken = remote_subscriptions.len();
		assert!(
			taken == 0,
			"a single-threaded subscribe must never carry a remote subscription (taken={taken}); resolution \
			 rejects remote subscriptions before registration, so a non-empty list means a remote stream \
			 was accepted with no task to drain it"
		);
	}
	let _ = remote_subscriptions;
	Vec::new()
}

#[cfg(not(reifydb_single_threaded))]
#[inline]
pub(crate) fn spawn_remote_proxies<S: WireSink>(
	registry: &Arc<SubscriptionRegistry<S>>,
	remote_subscriptions: Vec<(SubscriptionId, RemoteSubscription)>,
	shutdown: &WatchReceiver<bool>,
) -> Vec<(SubscriptionId, JoinHandle<()>)> {
	let mut remote_handles = Vec::with_capacity(remote_subscriptions.len());
	for (subscription_id, remote_sub) in remote_subscriptions {
		let registry = Arc::clone(registry);
		let proxy_shutdown = shutdown.clone();
		let handle = spawn(async move {
			run_remote_proxy(registry, subscription_id, remote_sub, proxy_shutdown).await;
		});
		remote_handles.push((subscription_id, handle));
	}
	remote_handles
}

#[cfg(not(reifydb_single_threaded))]
async fn run_remote_proxy<S: WireSink>(
	registry: Arc<SubscriptionRegistry<S>>,
	subscription_id: SubscriptionId,
	remote_sub: RemoteSubscription,
	shutdown: WatchReceiver<bool>,
) {
	let registry_push = Arc::clone(&registry);
	let proxied = proxy_remote_to_sink(remote_sub, shutdown, move |payload| {
		registry_push.push_payload(subscription_id, payload)
	})
	.await;
	end_remote_proxy(proxied);
	registry.close(subscription_id);
}

#[cfg(not(reifydb_single_threaded))]
pub(crate) fn end_remote_proxy(result: Result<(), ValueError>) {
	match result {
		Ok(()) => {}
		Err(error) if error.0.code == "CONNECTION_LOST" => {}
		Err(error) => panic!("remote subscription proxy failed: {error}"),
	}
}
