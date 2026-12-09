// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]

use std::fmt;

use reifydb_client::{
	EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient, GrpcClientOptions, GrpcEphemeralSubscription,
	RawChangePayload, ReconnectOptions, WireFormat, reconnect_attempts::ReconnectAttempts,
	value::error::ValueError,
};
use tokio::{select, sync::watch};

#[derive(Debug)]
pub enum RemoteEphemeralSubscriptionError {
	Connect(String),
	EphemeralSubscribe(String),
}

impl fmt::Display for RemoteEphemeralSubscriptionError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			RemoteEphemeralSubscriptionError::Connect(e) => write!(f, "Failed to connect to remote: {}", e),
			RemoteEphemeralSubscriptionError::EphemeralSubscribe(e) => {
				write!(f, "Remote subscribe failed: {}", e)
			}
		}
	}
}

pub struct RemoteEphemeralSubscription {
	inner: GrpcEphemeralSubscription,
	ephemeral_subscription_id: String,
}

impl RemoteEphemeralSubscription {
	pub fn ephemeral_subscription_id(&self) -> &str {
		&self.ephemeral_subscription_id
	}
}

pub async fn connect_remote(
	address: &str,
	body: &str,
	config: EphemeralSubscriptionConfig,
	token: Option<&str>,
	wire_format: WireFormat,
) -> Result<RemoteEphemeralSubscription, RemoteEphemeralSubscriptionError> {
	let options = GrpcClientOptions {
		format: wire_format,
		reconnect: ReconnectOptions {
			reconnect_attempts_max: ReconnectAttempts::new(0),
			..Default::default()
		},
	};
	let mut client = GrpcClient::connect_with_options(address, options)
		.await
		.map_err(|e| RemoteEphemeralSubscriptionError::Connect(e.to_string()))?;
	if let Some(t) = token {
		client.authenticate(t);
	}
	let sub = client
		.ephemeral_subscribe(&[EphemeralSubscribeItem::new(body, config)])
		.await
		.map_err(|e| RemoteEphemeralSubscriptionError::EphemeralSubscribe(e.to_string()))?
		.into_iter()
		.next()
		.ok_or_else(|| {
			RemoteEphemeralSubscriptionError::EphemeralSubscribe(
				"remote acknowledged no subscription".to_string(),
			)
		})?;
	let ephemeral_subscription_id = sub.ephemeral_subscription_id().to_string();
	Ok(RemoteEphemeralSubscription {
		inner: sub,
		ephemeral_subscription_id,
	})
}

pub async fn proxy_remote_to_sink<F>(
	mut remote_sub: RemoteEphemeralSubscription,
	mut shutdown: watch::Receiver<bool>,
	mut sink: F,
) -> Result<(), ValueError>
where
	F: FnMut(RawChangePayload) -> bool + Send + 'static,
{
	loop {
		select! {
			payload = remote_sub.inner.ephemeral_recv_raw() => {
				match payload? {
					Some(payload) => {
						if !sink(payload) {
							break;
						}
					}
					None => break,
				}
			}
			_ = shutdown.changed() => break,
		}
	}
	Ok(())
}
