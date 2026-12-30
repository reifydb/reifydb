// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine_api::{engine::StandardEngine, ephemeral_subscription::EphemeralSubscriptionServiceRef};
use reifydb_model::{
	error::diagnostic::internal::internal, interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_value::error::{Diagnostic, ValueError};
#[cfg(not(reifydb_single_threaded))]
use tokio::task::spawn_blocking;

pub fn cleanup_ephemeral_subscription_sync(
	engine: &StandardEngine,
	ephemeral_subscription_id: EphemeralSubscriptionId,
) -> Result<(), ValueError> {
	unregister(engine, ephemeral_subscription_id).map_err(|cause| {
		ValueError(Box::new(Diagnostic {
			cause: Some(cause.0),
			..internal(format!("could not unregister subscription {}", ephemeral_subscription_id))
		}))
	})
}

fn unregister(engine: &StandardEngine, ephemeral_subscription_id: EphemeralSubscriptionId) -> Result<(), ValueError> {
	engine.ioc()
		.resolve::<EphemeralSubscriptionServiceRef>()?
		.unregister_ephemeral_subscription(&ephemeral_subscription_id)?;
	Ok(())
}

#[cfg(not(reifydb_single_threaded))]
pub async fn cleanup_ephemeral_subscription(
	engine: &StandardEngine,
	ephemeral_subscription_id: EphemeralSubscriptionId,
) -> Result<(), ValueError> {
	let engine = engine.clone();

	spawn_blocking(move || cleanup_ephemeral_subscription_sync(&engine, ephemeral_subscription_id)).await.map_err(
		|e| {
			ValueError(Box::new(internal(format!(
				"could not unregister subscription {}: blocking task error: {:?}",
				ephemeral_subscription_id, e
			))))
		},
	)?
}
