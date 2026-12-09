// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_sub_server::{auth::AuthError, format::WireFormat};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::{duration::Duration, uuid::Uuid7};
use tokio::{runtime::Builder, sync::mpsc};

use super::cleanup_connection_ephemeral_subscriptions;
use crate::{
	ephemeral_subscription::registry::{EphemeralSubscriptionRegistry, WsWireSink},
	handler::auth::auth_error_response,
};

#[test]
fn storage_failure_reports_an_internal_error_not_a_failed_auth() {
	assert_eq!(
		auth_error_response(&AuthError::InvalidToken).0,
		"AUTH_FAILED",
		"a token that was never issued is the client's fault"
	);
	assert_eq!(auth_error_response(&AuthError::Expired).0, "AUTH_FAILED", "an expired token is the client's fault");
	assert_eq!(
		auth_error_response(&AuthError::Internal).0,
		"INTERNAL_ERROR",
		"authentication that could not reach storage is the server's fault"
	);
}

#[test]
fn a_closing_connection_that_cannot_unregister_its_ephemeral_subscriptions_fails() {
	let engine = TestEngine::new();
	let (clock, rng) = (engine.inner().clock().clone(), engine.inner().rng().clone());
	let registry = Arc::new(EphemeralSubscriptionRegistry::new(clock.clone()));
	let connection_id = Uuid7::generate(&clock, &rng);
	let (push_tx, _push_rx) = mpsc::unbounded_channel();
	registry.ephemeral_subscribe(
		EphemeralSubscriptionId(11),
		connection_id,
		WsWireSink::new(push_tx),
		WireFormat::Frames,
		None,
		Duration::zero(),
		Duration::zero(),
	);

	let error = Builder::new_current_thread()
		.enable_all()
		.build()
		.expect("test runtime")
		.block_on(cleanup_connection_ephemeral_subscriptions(engine.inner(), &registry, connection_id))
		.expect_err("the engine has no subscription service, so unregistering must fail");

	assert!(
		error.0.message.contains("could not unregister subscription 11"),
		"the failure must name the subscription: {}",
		error.0.message
	);
}
