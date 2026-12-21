// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome, HydrationConfig},
	id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_rql_syntax::print::map::SourceMap;
use reifydb_value::{
	params::Params,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::debug;

use crate::{errors::CreateEphemeralSubscriptionError, host::EphemeralSubscribeHost};

pub enum CreateEphemeralSubscriptionResult {
	Local {
		id: EphemeralSubscriptionId,
		hydration: HydrationConfig,
		throttle: Option<Duration>,
		linger: Option<Duration>,
	},
	Remote {
		address: String,
		body: String,
		map: SourceMap,
		token: Option<String>,
		hydration: HydrationConfig,
		throttle: Option<Duration>,
		linger: Option<Duration>,
	},
}

pub async fn create_ephemeral_subscription<H: EphemeralSubscribeHost>(
	host: &H,
	identity: IdentityId,
	query: &str,
	params: Params,
	options: EphemeralSubscribeOptions,
) -> Result<CreateEphemeralSubscriptionResult, CreateEphemeralSubscriptionError<H::Error>> {
	debug!("Ephemeral subscription query: {}", query);

	let outcome = host
		.execute_ephemeral_subscribe(identity, query.to_string(), params, options.clone())
		.await
		.map_err(CreateEphemeralSubscriptionError::Execute)?;

	Ok(match outcome {
		EphemeralSubscribeOutcome::Local {
			id,
		} => CreateEphemeralSubscriptionResult::Local {
			id,
			hydration: options.hydration,
			throttle: options.throttle,
			linger: options.linger,
		},
		EphemeralSubscribeOutcome::Remote {
			address,
			body,
			map,
			token,
		} => CreateEphemeralSubscriptionResult::Remote {
			address,
			body,
			map,
			token,
			hydration: options.hydration,
			throttle: options.throttle,
			linger: options.linger,
		},
	})
}
