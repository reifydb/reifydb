// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::actors::server::Operation;
use reifydb_model::interface::catalog::ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome};
use reifydb_sub_core::host::{EphemeralSubscribeContext, EphemeralSubscribeHost};
use reifydb_value::{params::Params, value::identity::IdentityId};

use crate::{
	dispatch::dispatch_ephemeral_subscribe,
	execute::ExecuteError,
	interceptor::{RequestContext, RequestMetadata},
	state::AppState,
};

pub struct ServerEphemeralSubscribeHost<'a> {
	state: &'a AppState,
	metadata: RequestMetadata,
	context: EphemeralSubscribeContext,
}

impl<'a> ServerEphemeralSubscribeHost<'a> {
	pub fn new(state: &'a AppState, metadata: RequestMetadata) -> Self {
		let context = EphemeralSubscribeContext::new(
			state.engine_clone(),
			state.clock().clone(),
			state.rng().clone(),
			state.ephemeral_subscribe_rows_max(),
			state.ephemeral_subscribe_rows_default(),
			state.ephemeral_subscribe_min_throttle(),
			state.ephemeral_subscribe_min_linger(),
			state.ephemeral_subscribe_max_throttle(),
			state.ephemeral_subscribe_max_linger(),
		);
		Self {
			state,
			metadata,
			context,
		}
	}
}

impl EphemeralSubscribeHost for ServerEphemeralSubscribeHost<'_> {
	type Error = ExecuteError;

	fn context(&self) -> &EphemeralSubscribeContext {
		&self.context
	}

	async fn execute_ephemeral_subscribe(
		&self,
		identity: IdentityId,
		query: String,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> Result<EphemeralSubscribeOutcome, Self::Error> {
		let ctx = RequestContext {
			identity,
			operation: Operation::EphemeralSubscribe,
			rql: query,
			params,
			metadata: self.metadata.clone(),
		};
		dispatch_ephemeral_subscribe(self.state, ctx, options).await
	}
}

impl AppState {
	pub fn ephemeral_subscribe_host(&self, metadata: RequestMetadata) -> ServerEphemeralSubscribeHost<'_> {
		ServerEphemeralSubscribeHost::new(self, metadata)
	}
}
