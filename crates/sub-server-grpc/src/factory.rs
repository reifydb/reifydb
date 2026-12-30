// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_auth::service::AuthService;
use reifydb_core::util::ioc::IocContainer;
use reifydb_engine_api::{engine::StandardEngine, ephemeral_subscription::EphemeralSubscriptionServiceRef};
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{clock::Clock, rng::Rng},
};
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_sub_server::{
	interceptor::RequestInterceptorChain,
	state::{AppState, StateConfig},
};
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_sub_subscription_ephemeral::{poller::StoreBackedPoller, store::EphemeralSubscriptionStore};
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, server::connections::Connections},
};
use tokio::runtime::Handle;

use crate::subsystem::GrpcSubsystem;

pub struct GrpcConfigurator {
	bind_addr: Option<String>,
	admin_bind_addr: Option<String>,
	connections_max: Connections,
	query_timeout: Duration,
	request_timeout: Duration,
	poll_batch_size: usize,
	keepalive_interval: Duration,
	keepalive_timeout: Duration,
}

impl Default for GrpcConfigurator {
	fn default() -> Self {
		Self::new()
	}
}

impl GrpcConfigurator {
	pub fn new() -> Self {
		Self {
			bind_addr: None,
			admin_bind_addr: None,
			connections_max: Connections::new(10_000),
			query_timeout: Duration::from_seconds(30).unwrap(),
			request_timeout: Duration::from_seconds(60).unwrap(),
			poll_batch_size: 100,
			keepalive_interval: Duration::from_seconds(30).unwrap(),
			keepalive_timeout: Duration::from_seconds(20).unwrap(),
		}
	}

	pub fn bind_addr(mut self, addr: impl Into<String>) -> Self {
		self.bind_addr = Some(addr.into());
		self
	}

	pub fn admin_bind_addr(mut self, addr: impl Into<String>) -> Self {
		self.admin_bind_addr = Some(addr.into());
		self
	}

	pub fn connections_max(mut self, max: Connections) -> Self {
		self.connections_max = max;
		self
	}

	pub fn query_timeout(mut self, timeout: Duration) -> Self {
		self.query_timeout = timeout;
		self
	}

	pub fn request_timeout(mut self, timeout: Duration) -> Self {
		self.request_timeout = timeout;
		self
	}

	pub fn poll_batch_size(mut self, size: usize) -> Self {
		self.poll_batch_size = size;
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

	pub(crate) fn configure(self) -> GrpcConfig {
		GrpcConfig {
			bind_addr: self.bind_addr,
			admin_bind_addr: self.admin_bind_addr,
			connections_max: self.connections_max,
			query_timeout: self.query_timeout,
			request_timeout: self.request_timeout,
			poll_batch_size: self.poll_batch_size,
			keepalive_interval: self.keepalive_interval,
			keepalive_timeout: self.keepalive_timeout,
		}
	}
}

#[derive(Clone, Debug)]
pub struct GrpcConfig {
	pub bind_addr: Option<String>,

	pub admin_bind_addr: Option<String>,
	pub connections_max: Connections,
	pub query_timeout: Duration,
	pub request_timeout: Duration,
	pub poll_batch_size: usize,
	pub keepalive_interval: Duration,
	pub keepalive_timeout: Duration,
}

impl Default for GrpcConfig {
	fn default() -> Self {
		GrpcConfigurator::new().configure()
	}
}

pub struct GrpcSubsystemFactory {
	config_fn: Box<dyn FnOnce() -> GrpcConfig + Send>,
}

impl GrpcSubsystemFactory {
	pub fn new<F>(configurator: F) -> Self
	where
		F: FnOnce(GrpcConfigurator) -> GrpcConfigurator + Send + 'static,
	{
		Self {
			config_fn: Box::new(move || configurator(GrpcConfigurator::new()).configure()),
		}
	}
}

type ResolvedDeps = (
	StandardEngine,
	ActorSpawner,
	Clock,
	Rng,
	Handle,
	RequestInterceptorChain,
	Option<Arc<StoreBackedPoller>>,
	Option<DurableSubscriptionConsumers>,
	AuthService,
);

impl SubsystemFactory for GrpcSubsystemFactory {
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let config = (self.config_fn)();

		let (
			engine,
			spawner,
			clock,
			rng,
			handle,
			interceptors,
			ephemeral_subscription_poller,
			durable,
			auth_service,
		) = Self::resolve_dependencies(ioc, config.poll_batch_size)?;

		let state = Self::build_app_state(&config, engine, spawner, interceptors, &clock, &rng, auth_service);

		let subsystem = GrpcSubsystem::new(
			config.bind_addr.clone(),
			config.admin_bind_addr.clone(),
			state,
			handle,
			ephemeral_subscription_poller,
			durable,
		)?;

		Ok(Box::new(subsystem))
	}
}

impl GrpcSubsystemFactory {
	#[inline]
	fn resolve_dependencies(ioc: &IocContainer, poll_batch_size: usize) -> Result<ResolvedDeps, ValueError> {
		let engine = ioc.resolve::<StandardEngine>()?;
		let spawner = ioc.resolve::<ActorSpawner>()?;
		let clock = ioc.resolve::<Clock>()?;
		let rng = ioc.resolve::<Rng>()?;
		let handle = ioc.resolve::<Handle>()?;
		let interceptors = ioc.resolve::<RequestInterceptorChain>().unwrap_or_default();
		let ephemeral_subscription_poller = match ioc.resolve::<Arc<EphemeralSubscriptionStore>>() {
			Ok(store) => Some(Arc::new(StoreBackedPoller::new(
				store,
				ioc.resolve::<EphemeralSubscriptionServiceRef>()?,
				poll_batch_size,
			))),
			Err(_) => None,
		};
		let durable = ioc.resolve::<DurableSubscriptionConsumers>().ok();
		let auth_service = ioc.resolve::<AuthService>()?;

		Ok((
			engine,
			spawner,
			clock,
			rng,
			handle,
			interceptors,
			ephemeral_subscription_poller,
			durable,
			auth_service,
		))
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	fn build_app_state(
		config: &GrpcConfig,
		engine: StandardEngine,
		spawner: ActorSpawner,
		interceptors: RequestInterceptorChain,
		clock: &Clock,
		rng: &Rng,
		auth_service: AuthService,
	) -> AppState {
		let query_config = StateConfig::new()
			.query_timeout(config.query_timeout)
			.request_timeout(config.request_timeout)
			.connections_max(config.connections_max)
			.keepalive_interval(config.keepalive_interval)
			.keepalive_timeout(config.keepalive_timeout);

		AppState::new(spawner, engine, auth_service, query_config, interceptors, clock.clone(), rng.clone())
	}
}
