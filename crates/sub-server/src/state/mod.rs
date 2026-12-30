// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_auth::service::AuthService;
use reifydb_core::actors::server::ServerMessage;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSpawner},
	context::{clock::Clock, rng::Rng},
};
use reifydb_value::value::{
	duration::Duration, ephemeral_subscription::rows_max::RowsMax, server::connections::Connections,
};
use tracing::instrument;

use crate::{
	actor::{ServerActor, ServerActorHandle},
	interceptor::RequestInterceptorChain,
};

#[derive(Debug, Clone)]
pub struct StateConfig {
	pub query_timeout: Duration,

	pub request_timeout: Duration,

	pub connections_max: Connections,

	pub admin_enabled: bool,

	pub ephemeral_subscribe_rows_max: RowsMax,

	pub ephemeral_subscribe_rows_default: RowsMax,

	pub ephemeral_subscribe_min_throttle: Duration,

	pub ephemeral_subscribe_min_linger: Duration,

	pub ephemeral_subscribe_max_throttle: Duration,

	pub ephemeral_subscribe_max_linger: Duration,

	pub client_wait_max: Duration,

	pub claim_wait_max: Duration,

	pub claim_lease_ttl: Duration,

	pub claim_max_parked: usize,

	pub keepalive_interval: Duration,

	pub keepalive_timeout: Duration,
}

impl Default for StateConfig {
	fn default() -> Self {
		Self {
			query_timeout: Duration::from_seconds(30).unwrap(),
			request_timeout: Duration::from_seconds(60).unwrap(),
			connections_max: Connections::new(10_000),
			admin_enabled: false,
			ephemeral_subscribe_rows_max: RowsMax::new(1_024),
			ephemeral_subscribe_rows_default: RowsMax::new(25),
			ephemeral_subscribe_min_throttle: Duration::from_milliseconds(50).unwrap(),
			ephemeral_subscribe_min_linger: Duration::zero(),
			ephemeral_subscribe_max_throttle: Duration::from_seconds(60).unwrap(),
			ephemeral_subscribe_max_linger: Duration::from_seconds(60).unwrap(),
			client_wait_max: Duration::from_seconds(30).unwrap(),
			claim_wait_max: Duration::from_seconds(60).unwrap(),
			claim_lease_ttl: Duration::from_seconds(30).unwrap(),
			claim_max_parked: 10_000,
			keepalive_interval: Duration::from_seconds(30).unwrap(),
			keepalive_timeout: Duration::from_seconds(20).unwrap(),
		}
	}
}

impl StateConfig {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn query_timeout(mut self, timeout: Duration) -> Self {
		self.query_timeout = timeout;
		self
	}

	pub fn request_timeout(mut self, timeout: Duration) -> Self {
		self.request_timeout = timeout;
		self
	}

	pub fn connections_max(mut self, max: Connections) -> Self {
		self.connections_max = max;
		self
	}

	pub fn admin_enabled(mut self, enabled: bool) -> Self {
		self.admin_enabled = enabled;
		self
	}

	pub fn ephemeral_subscribe_rows_max(mut self, max: RowsMax) -> Self {
		self.ephemeral_subscribe_rows_max = max;
		self
	}

	pub fn ephemeral_subscribe_rows_default(mut self, rows: RowsMax) -> Self {
		self.ephemeral_subscribe_rows_default = rows;
		self
	}

	pub fn ephemeral_subscribe_min_throttle(mut self, interval: Duration) -> Self {
		self.ephemeral_subscribe_min_throttle = interval;
		self
	}

	pub fn ephemeral_subscribe_min_linger(mut self, interval: Duration) -> Self {
		self.ephemeral_subscribe_min_linger = interval;
		self
	}

	pub fn ephemeral_subscribe_max_throttle(mut self, interval: Duration) -> Self {
		self.ephemeral_subscribe_max_throttle = interval;
		self
	}

	pub fn ephemeral_subscribe_max_linger(mut self, interval: Duration) -> Self {
		self.ephemeral_subscribe_max_linger = interval;
		self
	}

	pub fn client_wait_max(mut self, max: Duration) -> Self {
		self.client_wait_max = max;
		self
	}

	pub fn claim_wait_max(mut self, budget: Duration) -> Self {
		self.claim_wait_max = budget;
		self
	}

	pub fn claim_lease_ttl(mut self, ttl: Duration) -> Self {
		self.claim_lease_ttl = ttl;
		self
	}

	pub fn claim_max_parked(mut self, max: usize) -> Self {
		self.claim_max_parked = max;
		self
	}

	pub fn keepalive_interval(mut self, interval: Duration) -> Self {
		self.keepalive_interval = interval;
		self
	}

	pub fn keepalive_timeout(mut self, timeout: Duration) -> Self {
		self.keepalive_timeout = timeout;
		self
	}
}

#[derive(Clone)]
pub struct AppState {
	spawner: ActorSpawner,
	engine: StandardEngine,
	auth_service: AuthService,
	config: StateConfig,
	request_interceptors: RequestInterceptorChain,
	clock: Clock,
	rng: Rng,
}

impl AppState {
	pub fn new(
		spawner: ActorSpawner,
		engine: StandardEngine,
		auth_service: AuthService,
		config: StateConfig,
		request_interceptors: RequestInterceptorChain,
		clock: Clock,
		rng: Rng,
	) -> Self {
		Self {
			spawner,
			engine,
			auth_service,
			config,
			request_interceptors,
			clock,
			rng,
		}
	}

	pub fn clone_with_config(&self, config: StateConfig) -> Self {
		Self {
			spawner: self.spawner.clone(),
			engine: self.engine.clone(),
			auth_service: self.auth_service.clone(),
			config,
			request_interceptors: self.request_interceptors.clone(),
			clock: self.clock.clone(),
			rng: self.rng.clone(),
		}
	}

	#[inline]
	pub fn spawner(&self) -> ActorSpawner {
		self.spawner.clone()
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
	pub fn config(&self) -> &StateConfig {
		&self.config
	}

	#[inline]
	pub fn query_timeout(&self) -> Duration {
		self.config.query_timeout
	}

	#[inline]
	pub fn request_timeout(&self) -> Duration {
		self.config.request_timeout
	}

	#[inline]
	pub fn client_wait_max(&self) -> Duration {
		self.config.client_wait_max
	}

	#[inline]
	pub fn connections_max(&self) -> Connections {
		self.config.connections_max
	}

	#[inline]
	pub fn keepalive_interval(&self) -> Duration {
		self.config.keepalive_interval
	}

	#[inline]
	pub fn keepalive_timeout(&self) -> Duration {
		self.config.keepalive_timeout
	}

	#[inline]
	pub fn admin_enabled(&self) -> bool {
		self.config.admin_enabled
	}

	#[inline]
	pub fn ephemeral_subscribe_rows_max(&self) -> RowsMax {
		self.config.ephemeral_subscribe_rows_max
	}

	#[inline]
	pub fn ephemeral_subscribe_rows_default(&self) -> RowsMax {
		self.config.ephemeral_subscribe_rows_default
	}

	#[inline]
	pub fn ephemeral_subscribe_min_throttle(&self) -> Duration {
		self.config.ephemeral_subscribe_min_throttle
	}

	#[inline]
	pub fn ephemeral_subscribe_max_throttle(&self) -> Duration {
		self.config.ephemeral_subscribe_max_throttle
	}

	#[inline]
	pub fn ephemeral_subscribe_max_linger(&self) -> Duration {
		self.config.ephemeral_subscribe_max_linger
	}

	#[inline]
	pub fn claim_wait_max(&self) -> Duration {
		self.config.claim_wait_max
	}

	#[inline]
	pub fn claim_lease_ttl(&self) -> Duration {
		self.config.claim_lease_ttl
	}

	#[inline]
	pub fn claim_max_parked(&self) -> usize {
		self.config.claim_max_parked
	}

	pub fn clamp_throttle(&self, requested: Option<Duration>) -> Duration {
		match requested {
			Some(d) if !d.is_zero() => d.max(self.config.ephemeral_subscribe_min_throttle),
			_ => Duration::zero(),
		}
	}

	#[inline]
	pub fn ephemeral_subscribe_min_linger(&self) -> Duration {
		self.config.ephemeral_subscribe_min_linger
	}

	pub fn clamp_linger(&self, requested: Option<Duration>) -> Duration {
		match requested {
			Some(d) if !d.is_zero() => d.max(self.config.ephemeral_subscribe_min_linger),
			_ => Duration::zero(),
		}
	}

	#[inline]
	pub fn request_interceptors(&self) -> &RequestInterceptorChain {
		&self.request_interceptors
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
	pub fn auth_service(&self) -> &AuthService {
		&self.auth_service
	}

	#[instrument(name = "actor::spawn_server", level = "trace", skip_all)]
	pub fn spawn_server_actor(&self) -> (ActorRef<ServerMessage>, ServerActorHandle) {
		let actor = ServerActor::new(self.engine.clone(), self.auth_service.clone(), self.clock.clone());
		let handle = self.spawner.spawn_ephemeral("server-req", actor);
		let actor_ref = handle.actor_ref().clone();
		(actor_ref, ServerActorHandle::new(handle))
	}
}

#[cfg(test)]
pub mod tests;
