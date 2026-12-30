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
	byte_size::ByteSize,
	error::ValueError,
	value::{duration::Duration, server::connections::Connections},
};
use tokio::runtime::Handle;

use crate::subsystem::WsSubsystem;

pub struct WsConfigurator {
	bind_addr: Option<String>,

	admin_bind_addr: Option<String>,

	connections_max: Connections,

	query_timeout: Duration,
	claim_wait_max: Duration,

	frame_size_max: ByteSize,

	runtime: Option<Handle>,

	poll_batch_size: usize,

	keepalive_interval: Duration,
	keepalive_timeout: Duration,
}

impl Default for WsConfigurator {
	fn default() -> Self {
		Self {
			bind_addr: None,
			admin_bind_addr: None,
			connections_max: Connections::new(10_000),
			query_timeout: Duration::from_seconds(30).unwrap(),
			claim_wait_max: Duration::from_seconds(60).unwrap(),
			frame_size_max: ByteSize::from_mib(16),
			runtime: None,
			poll_batch_size: 100,
			keepalive_interval: Duration::from_seconds(30).unwrap(),
			keepalive_timeout: Duration::from_seconds(20).unwrap(),
		}
	}
}

impl WsConfigurator {
	pub fn new() -> Self {
		Self::default()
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

	pub fn claim_wait_max(mut self, budget: Duration) -> Self {
		self.claim_wait_max = budget;
		self
	}

	pub fn query_timeout(mut self, timeout: Duration) -> Self {
		self.query_timeout = timeout;
		self
	}

	pub fn frame_size_max(mut self, size: ByteSize) -> Self {
		self.frame_size_max = size;
		self
	}

	pub fn runtime(mut self, runtime: Handle) -> Self {
		self.runtime = Some(runtime);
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

	pub(crate) fn configure(self) -> WsConfig {
		WsConfig {
			bind_addr: self.bind_addr,
			admin_bind_addr: self.admin_bind_addr,
			connections_max: self.connections_max,
			query_timeout: self.query_timeout,
			claim_wait_max: self.claim_wait_max,
			frame_size_max: self.frame_size_max,
			runtime: self.runtime,
			poll_batch_size: self.poll_batch_size,
			keepalive_interval: self.keepalive_interval,
			keepalive_timeout: self.keepalive_timeout,
		}
	}
}

#[derive(Clone, Debug)]
pub struct WsConfig {
	pub bind_addr: Option<String>,

	pub admin_bind_addr: Option<String>,

	pub connections_max: Connections,

	pub query_timeout: Duration,

	pub claim_wait_max: Duration,

	pub frame_size_max: ByteSize,

	pub runtime: Option<Handle>,

	pub poll_batch_size: usize,

	pub keepalive_interval: Duration,

	pub keepalive_timeout: Duration,
}

impl Default for WsConfig {
	fn default() -> Self {
		WsConfigurator::new().configure()
	}
}

pub struct WsSubsystemFactory {
	config_fn: Box<dyn FnOnce() -> WsConfig + Send>,
}

impl WsSubsystemFactory {
	pub fn new<F>(configurator: F) -> Self
	where
		F: FnOnce(WsConfigurator) -> WsConfigurator + Send + 'static,
	{
		Self {
			config_fn: Box::new(move || configurator(WsConfigurator::new()).configure()),
		}
	}
}

impl SubsystemFactory for WsSubsystemFactory {
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let config = (self.config_fn)();

		let engine = ioc.resolve::<StandardEngine>()?;
		let spawner = ioc.resolve::<ActorSpawner>()?;
		let clock = ioc.resolve::<Clock>()?;
		let rng = ioc.resolve::<Rng>()?;
		let ioc_handle = ioc.resolve::<Handle>()?;

		let query_config = StateConfig::new()
			.query_timeout(config.query_timeout)
			.connections_max(config.connections_max)
			.claim_wait_max(config.claim_wait_max)
			.keepalive_interval(config.keepalive_interval)
			.keepalive_timeout(config.keepalive_timeout);

		let interceptors = ioc.resolve::<RequestInterceptorChain>().unwrap_or_default();
		let handle = config.runtime.unwrap_or(ioc_handle);

		let auth_service = ioc.resolve::<AuthService>()?;

		let state = AppState::new(
			spawner,
			engine,
			auth_service,
			query_config,
			interceptors,
			clock.clone(),
			rng.clone(),
		);
		let ephemeral_subscription_poller = match ioc.resolve::<Arc<EphemeralSubscriptionStore>>() {
			Ok(store) => Some(Arc::new(StoreBackedPoller::new(
				store,
				ioc.resolve::<EphemeralSubscriptionServiceRef>()?,
				config.poll_batch_size,
			))),
			Err(_) => None,
		};
		let durable = ioc.resolve::<DurableSubscriptionConsumers>().ok();
		let subsystem = WsSubsystem::new(
			config.bind_addr.clone(),
			config.admin_bind_addr.clone(),
			state,
			handle,
			ephemeral_subscription_poller,
			durable,
		)?;
		ioc.register_service(subsystem.acceptor());

		Ok(Box::new(subsystem))
	}
}
