// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt::{Debug, Display},
	future::Future,
};

use reifydb_engine::engine::StandardEngine;
use reifydb_model::interface::catalog::ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome};
use reifydb_runtime::context::{clock::Clock, rng::Rng};
use reifydb_value::{
	params::Params,
	value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows, identity::IdentityId},
};

#[derive(Clone)]
pub struct EphemeralSubscribeContext {
	engine: StandardEngine,
	clock: Clock,
	rng: Rng,
	hydration_rows_max: HydrationRows,
	throttle_min: Duration,
	linger_min: Duration,
}

impl EphemeralSubscribeContext {
	pub fn new(
		engine: StandardEngine,
		clock: Clock,
		rng: Rng,
		hydration_rows_max: HydrationRows,
		throttle_min: Duration,
		linger_min: Duration,
	) -> Self {
		Self {
			engine,
			clock,
			rng,
			hydration_rows_max,
			throttle_min,
			linger_min,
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

	#[inline]
	pub fn hydration_rows_max(&self) -> HydrationRows {
		self.hydration_rows_max
	}

	pub fn clamp_throttle(&self, requested: Option<Duration>) -> Duration {
		match requested {
			Some(d) if !d.is_zero() => d.max(self.throttle_min),
			_ => Duration::zero(),
		}
	}

	pub fn clamp_linger(&self, requested: Option<Duration>) -> Duration {
		match requested {
			Some(d) if !d.is_zero() => d.max(self.linger_min),
			_ => Duration::zero(),
		}
	}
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
