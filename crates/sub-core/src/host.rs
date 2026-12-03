// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt::{Debug, Display},
	future::Future,
};

use reifydb_core::interface::catalog::subscription::{SubscribeOptions, SubscribeOutcome};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::context::{clock::Clock, rng::Rng};
use reifydb_value::{
	params::Params,
	value::{duration::Duration, identity::IdentityId, subscription::hydration_rows::HydrationRows},
};

#[derive(Clone)]
pub struct SubscribeContext {
	engine: StandardEngine,
	clock: Clock,
	rng: Rng,
	hydration_rows_max: HydrationRows,
	throttle_min: Duration,
	linger_min: Duration,
}

impl SubscribeContext {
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

pub trait SubscribeHost: Send + Sync {
	type Error: Debug + Display + Send + Sync + 'static;

	fn context(&self) -> &SubscribeContext;

	fn execute_subscribe(
		&self,
		identity: IdentityId,
		query: String,
		params: Params,
		options: SubscribeOptions,
	) -> impl Future<Output = Result<SubscribeOutcome, Self::Error>> + Send;
}
