// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt::{Debug, Display},
	future::Future,
};

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::interface::catalog::ephemeral_subscription::{
	EphemeralSubscribeOptions, EphemeralSubscribeOutcome, EphemeralSubscriptionRows,
};
use reifydb_runtime::context::{clock::Clock, rng::Rng};
use reifydb_value::{
	params::Params,
	value::{
		duration::Duration,
		ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
		identity::IdentityId,
	},
};
use tracing::warn;

#[derive(Clone)]
pub struct EphemeralSubscribeContext {
	engine: StandardEngine,
	clock: Clock,
	rng: Rng,
	rows_max: RowsMax,
	rows_default: RowsMax,
	throttle_min: Duration,
	linger_min: Duration,
	throttle_max: Duration,
	linger_max: Duration,
}

impl EphemeralSubscribeContext {
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		engine: StandardEngine,
		clock: Clock,
		rng: Rng,
		rows_max: RowsMax,
		rows_default: RowsMax,
		throttle_min: Duration,
		linger_min: Duration,
		throttle_max: Duration,
		linger_max: Duration,
	) -> Self {
		Self {
			engine,
			clock,
			rng,
			rows_max,
			rows_default,
			throttle_min,
			linger_min,
			throttle_max,
			linger_max,
		}
	}

	#[inline]
	pub fn engine(&self) -> &StandardEngine {
		&self.engine
	}

	#[inline]
	pub fn engine_clone(&self) -> StandardEngine {
		self.engine.clone()
	}

	#[inline]
	pub fn clock(&self) -> &Clock {
		&self.clock
	}

	#[inline]
	pub fn rng(&self) -> &Rng {
		&self.rng
	}

	pub fn resolve_rows(&self, requested: EphemeralSubscriptionRows) -> EphemeralSubscriptionRows {
		let limit = self.rows_max.rows();
		let hydrate = requested.hydrate.map(|rows| HydrateRows::new(cut("hydrate", rows.rows(), limit)));
		let rows_max = match (requested.rows_max, hydrate) {
			(Some(rows), _) => Some(RowsMax::new(cut("max_rows", rows.rows(), limit))),
			(None, Some(_)) => None,
			(None, None) => Some(self.rows_default.min(self.rows_max)),
		};
		EphemeralSubscriptionRows {
			hydrate,
			rows_max,
		}
	}

	pub fn clamp_throttle(&self, requested: Option<Duration>) -> Duration {
		match requested {
			Some(d) if !d.is_zero() => d.max(self.throttle_min).min(self.throttle_max),
			_ => Duration::zero(),
		}
	}

	pub fn clamp_linger(&self, requested: Option<Duration>) -> Duration {
		match requested {
			Some(d) if !d.is_zero() => d.max(self.linger_min).min(self.linger_max),
			_ => Duration::zero(),
		}
	}
}

fn cut(option: &str, requested: u64, limit: u64) -> u64 {
	if requested > limit {
		warn!(option, requested, limit, "subscription row option is above the server limit and was cut to it");
	}
	requested.min(limit)
}

pub trait EphemeralSubscribeHost: Send + Sync {
	type Error: Debug + Display + Send + Sync + 'static;

	fn context(&self) -> &EphemeralSubscribeContext;

	fn execute_ephemeral_subscribe(
		&self,
		identity: IdentityId,
		query: String,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> impl Future<Output = Result<EphemeralSubscribeOutcome, Self::Error>> + Send;
}
