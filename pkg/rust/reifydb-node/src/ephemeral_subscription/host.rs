// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	Database, IdentityId, Params, ValueError,
	engine::engine::StandardEngine,
	model::interface::catalog::ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
	runtime::context::rng::Rng,
	sub_core::host::{EphemeralSubscribeContext, EphemeralSubscribeHost},
	value::value::duration::Duration,
};
use reifydb_value::value::ephemeral_subscription::rows_max::RowsMax;

/// Matches the server defaults so a subscription that is refused here would be refused there too.
const ROWS_MAX: RowsMax = RowsMax::new(1_024);

const ROWS_DEFAULT: RowsMax = RowsMax::new(25);

/// Runs subscribe statements straight against the engine.
///
/// The server host routes the statement through the interceptor chain and the server actor because
/// a request arrived over a socket and carries metadata worth intercepting. Nothing arrives over a
/// socket here, so there is no chain to run and no timeout to enforce: an in-process caller that
/// wants to stop waiting simply stops calling.
pub struct NodeEphemeralSubscribeHost {
	context: EphemeralSubscribeContext,
}

impl NodeEphemeralSubscribeHost {
	pub fn new(db: &Database) -> Result<Self, ValueError> {
		let rng = db.engine().ioc().resolve::<Rng>()?;
		Ok(Self {
			context: EphemeralSubscribeContext::new(
				db.engine().clone(),
				db.clock().clone(),
				rng,
				ROWS_MAX,
				ROWS_DEFAULT,
				Duration::from_milliseconds(50).unwrap(),
				Duration::zero(),
				Duration::from_seconds(60).unwrap(),
				Duration::from_seconds(60).unwrap(),
			),
		})
	}

	#[inline]
	pub fn engine(&self) -> &StandardEngine {
		self.context.engine()
	}
}

impl EphemeralSubscribeHost for NodeEphemeralSubscribeHost {
	type Error = ValueError;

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
		self.engine().ephemeral_subscribe_as(identity, &query, params, options)
	}
}
