// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

#[cfg(not(reifydb_single_threaded))]
use reifydb_client::{
	EphemeralSubscriptionConfig as ClientEphemeralSubscriptionConfig, HydrationConfig as ClientHydrationConfig,
	Linger as ClientLinger, Throttle as ClientThrottle,
};
use reifydb_model::interface::catalog::{
	ephemeral_subscription::HydrationConfig, id::ephemeral_subscription::EphemeralSubscriptionId,
};
#[cfg(not(reifydb_single_threaded))]
use reifydb_engine::remote::position::remap;
use reifydb_rql_syntax::print::map::SourceMap;
#[cfg(not(reifydb_single_threaded))]
use reifydb_subscription::delivery::EphemeralSubscriptionDelivery;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::error::{Diagnostic, ValueError};
#[cfg(reifydb_single_threaded)]
use reifydb_value::reifydb_assertions;
use reifydb_value::value::duration::Duration;
#[cfg(not(reifydb_single_threaded))]
use tokio::spawn;
use tokio::{sync::watch::Receiver as WatchReceiver, task::JoinHandle};

#[cfg(not(reifydb_single_threaded))]
use crate::remote::{connect_remote, proxy_remote_to_sink};
use crate::{
	handler::EphemeralSubscribeError, registry::EphemeralSubscriptionRegistry, remote::RemoteEphemeralSubscription,
	wire_sink::WireSink,
};

#[cfg(reifydb_single_threaded)]
pub(crate) type ConnectedRemote = RemoteEphemeralSubscription;

#[cfg(not(reifydb_single_threaded))]
pub(crate) struct ConnectedRemote {
	stream: RemoteEphemeralSubscription,
	source: RemoteSource,
}

#[cfg(not(reifydb_single_threaded))]
pub(crate) struct RemoteSource {
	map: SourceMap,
	query: String,
}

#[cfg(not(reifydb_single_threaded))]
impl RemoteSource {
	pub(crate) fn locate(&self, error: ValueError) -> Diagnostic {
		let mut diagnostic = error.diagnostic();
		remap(&mut diagnostic, &self.map);
		diagnostic.with_rql(self.query.clone());
		diagnostic
	}
}

#[cfg(reifydb_single_threaded)]
#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn connect_remote_ephemeral_subscription<S: WireSink, E>(
	index: usize,
	_address: String,
	_body: String,
	_map: SourceMap,
	_query: &str,
	_ns_token: Option<String>,
	_hydration: HydrationConfig,
	_throttle: Option<Duration>,
	_linger: Option<Duration>,
	_format: S::Format,
) -> Result<ConnectedRemote, EphemeralSubscribeError<E>> {
	Err(EphemeralSubscribeError::RemoteConnect {
		index,
		message: "Remote subscriptions require a threaded runtime".to_string(),
	})
}

#[cfg(not(reifydb_single_threaded))]
#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn connect_remote_ephemeral_subscription<S: WireSink, E>(
	index: usize,
	address: String,
	body: String,
	map: SourceMap,
	query: &str,
	ns_token: Option<String>,
	hydration: HydrationConfig,
	throttle: Option<Duration>,
	linger: Option<Duration>,
	format: S::Format,
) -> Result<ConnectedRemote, EphemeralSubscribeError<E>> {
	let client_format = S::client_wire_format(format);
	let config = ClientEphemeralSubscriptionConfig {
		hydration: ClientHydrationConfig {
			enabled: hydration.enabled,
			rows_max: hydration.rows_max,
		},
		throttle: throttle.map(ClientThrottle::new),
		linger: linger.map(ClientLinger::new),
	};
	let source = RemoteSource {
		map,
		query: query.to_string(),
	};
	match connect_remote(&address, &body, config, ns_token.as_deref(), client_format).await {
		Ok(stream) => Ok(ConnectedRemote {
			stream,
			source,
		}),
		Err(e) => Err(rejected_or_connect(index, e.into_rejected(), &source)),
	}
}

#[cfg(not(reifydb_single_threaded))]
fn rejected_or_connect<E>(
	index: usize,
	rejected: Result<ValueError, String>,
	source: &RemoteSource,
) -> EphemeralSubscribeError<E> {
	match rejected {
		Ok(err) => EphemeralSubscribeError::RemoteRejected {
			index,
			diagnostic: Box::new(source.locate(err)),
		},
		Err(message) => EphemeralSubscribeError::RemoteConnect {
			index,
			message,
		},
	}
}

#[cfg(reifydb_single_threaded)]
#[inline]
pub(crate) fn spawn_remote_proxies<S: WireSink>(
	_registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	remote_ephemeral_subscriptions: Vec<(EphemeralSubscriptionId, ConnectedRemote)>,
	_shutdown: &WatchReceiver<bool>,
) -> Vec<(EphemeralSubscriptionId, JoinHandle<()>)> {
	reifydb_assertions! {
		let taken = remote_ephemeral_subscriptions.len();
		assert!(
			taken == 0,
			"a single-threaded subscribe must never carry a remote subscription (taken={taken}); resolution \
			 rejects remote ephemeral_subscriptions before registration, so a non-empty list means a remote stream \
			 was accepted with no task to drain it"
		);
	}
	let _ = remote_ephemeral_subscriptions;
	Vec::new()
}

#[cfg(not(reifydb_single_threaded))]
#[inline]
pub(crate) fn spawn_remote_proxies<S: WireSink>(
	registry: &Arc<EphemeralSubscriptionRegistry<S>>,
	remote_ephemeral_subscriptions: Vec<(EphemeralSubscriptionId, ConnectedRemote)>,
	shutdown: &WatchReceiver<bool>,
) -> Vec<(EphemeralSubscriptionId, JoinHandle<()>)> {
	let mut remote_handles = Vec::with_capacity(remote_ephemeral_subscriptions.len());
	for (ephemeral_subscription_id, remote) in remote_ephemeral_subscriptions {
		let registry = Arc::clone(registry);
		let proxy_shutdown = shutdown.clone();
		let handle = spawn(async move {
			run_remote_proxy(registry, ephemeral_subscription_id, remote, proxy_shutdown).await;
		});
		remote_handles.push((ephemeral_subscription_id, handle));
	}
	remote_handles
}

#[cfg(not(reifydb_single_threaded))]
async fn run_remote_proxy<S: WireSink>(
	registry: Arc<EphemeralSubscriptionRegistry<S>>,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	remote: ConnectedRemote,
	shutdown: WatchReceiver<bool>,
) {
	let registry_push = Arc::clone(&registry);
	let ConnectedRemote {
		stream,
		source,
	} = remote;
	let proxied = proxy_remote_to_sink(stream, shutdown, move |payload| {
		registry_push.push_payload(ephemeral_subscription_id, payload)
	})
	.await
	.map_err(|error| ValueError(Box::new(source.locate(error))));
	end_remote_proxy(&registry, ephemeral_subscription_id, proxied);
}

#[cfg(not(reifydb_single_threaded))]
pub(crate) fn end_remote_proxy<S: WireSink>(
	registry: &EphemeralSubscriptionRegistry<S>,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	result: Result<(), ValueError>,
) {
	match result {
		Err(error) if error.0.code != "CONNECTION_LOST" => {
			registry.terminate(&ephemeral_subscription_id, *error.0);
		}
		_ => {
			registry.close(ephemeral_subscription_id);
		}
	}
}
