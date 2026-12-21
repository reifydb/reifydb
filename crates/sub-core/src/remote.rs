// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(feature = "remote"))]
pub(crate) use disabled::RemoteEphemeralSubscription;
#[cfg(all(not(feature = "remote"), not(reifydb_single_threaded)))]
pub(crate) use disabled::{connect_remote, proxy_remote_to_sink};
#[cfg(feature = "remote")]
pub(crate) use reifydb_remote_proxy::RemoteEphemeralSubscription;
#[cfg(all(feature = "remote", not(reifydb_single_threaded)))]
pub(crate) use reifydb_remote_proxy::{connect_remote, proxy_remote_to_sink};

#[cfg(not(feature = "remote"))]
mod disabled {
	use std::fmt;

	use reifydb_client::{EphemeralSubscriptionConfig, RawChangePayload, WireFormat};
	use reifydb_value::error::ValueError;
	use tokio::sync::watch;

	#[derive(Debug)]
	pub struct RemoteEphemeralSubscriptionError;

	impl RemoteEphemeralSubscriptionError {
		pub fn into_rejected(self) -> Result<ValueError, String> {
			Err(self.to_string())
		}
	}

	impl fmt::Display for RemoteEphemeralSubscriptionError {
		fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
			write!(f, "Remote subscriptions require the `remote` feature of reifydb-sub-core")
		}
	}

	pub enum RemoteEphemeralSubscription {}

	pub async fn connect_remote(
		_address: &str,
		_body: &str,
		_config: EphemeralSubscriptionConfig,
		_token: Option<&str>,
		_wire_format: WireFormat,
	) -> Result<RemoteEphemeralSubscription, RemoteEphemeralSubscriptionError> {
		Err(RemoteEphemeralSubscriptionError)
	}

	pub async fn proxy_remote_to_sink<F>(
		remote_sub: RemoteEphemeralSubscription,
		_shutdown: watch::Receiver<bool>,
		_sink: F,
	) -> Result<(), ValueError>
	where
		F: FnMut(RawChangePayload) -> bool + Send + 'static,
	{
		match remote_sub {}
	}
}
