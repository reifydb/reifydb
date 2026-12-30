// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_auth::service::AuthService;
use reifydb_core::util::ioc::IocContainer;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{clock::Clock, rng::Rng},
};
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_sub_server::{
	interceptor::RequestInterceptorChain,
	state::{AppState, StateConfig},
};
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, server::connections::Connections},
};
use tokio::runtime::Handle;

use crate::subsystem::HttpSubsystem;

pub struct HttpConfigurator {
	bind_addr: Option<String>,
	admin_bind_addr: Option<String>,
	connections_max: Connections,
	client_wait_max: Duration,
	query_timeout: Duration,
	request_timeout: Duration,
	claim_wait_max: Duration,
	claim_max_parked: usize,
	spawner: Option<ActorSpawner>,
	clock: Option<Clock>,
	rng: Option<Rng>,
	handle: Option<Handle>,
}

impl Default for HttpConfigurator {
	fn default() -> Self {
		Self::new()
	}
}

impl HttpConfigurator {
	pub fn new() -> Self {
		Self {
			bind_addr: None,
			admin_bind_addr: None,
			connections_max: Connections::new(10_000),
			client_wait_max: Duration::from_seconds(30).unwrap(),
			query_timeout: Duration::from_seconds(30).unwrap(),
			request_timeout: Duration::from_seconds(60).unwrap(),
			claim_wait_max: Duration::from_seconds(60).unwrap(),
			claim_max_parked: 10_000,
			spawner: None,
			clock: None,
			rng: None,
			handle: None,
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

	pub fn client_wait_max(mut self, max: Duration) -> Self {
		self.client_wait_max = max;
		self
	}

	pub fn claim_wait_max(mut self, budget: Duration) -> Self {
		self.claim_wait_max = budget;
		self
	}

	pub fn claim_max_parked(mut self, max: usize) -> Self {
		self.claim_max_parked = max;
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

	pub fn spawner(mut self, spawner: ActorSpawner) -> Self {
		self.spawner = Some(spawner);
		self
	}

	pub fn clock(mut self, clock: Clock) -> Self {
		self.clock = Some(clock);
		self
	}

	pub fn rng(mut self, rng: Rng) -> Self {
		self.rng = Some(rng);
		self
	}

	pub fn handle(mut self, handle: Handle) -> Self {
		self.handle = Some(handle);
		self
	}

	pub(crate) fn configure(self) -> HttpConfig {
		HttpConfig {
			bind_addr: self.bind_addr,
			admin_bind_addr: self.admin_bind_addr,
			connections_max: self.connections_max,
			client_wait_max: self.client_wait_max,
			query_timeout: self.query_timeout,
			request_timeout: self.request_timeout,
			claim_wait_max: self.claim_wait_max,
			claim_max_parked: self.claim_max_parked,
			spawner: self.spawner,
			clock: self.clock,
			rng: self.rng,
			handle: self.handle,
		}
	}
}

#[derive(Clone)]
pub struct HttpConfig {
	pub bind_addr: Option<String>,

	pub admin_bind_addr: Option<String>,

	pub connections_max: Connections,

	pub client_wait_max: Duration,

	pub query_timeout: Duration,

	pub request_timeout: Duration,

	pub claim_wait_max: Duration,

	pub claim_max_parked: usize,

	pub spawner: Option<ActorSpawner>,

	pub clock: Option<Clock>,

	pub rng: Option<Rng>,

	pub handle: Option<Handle>,
}

impl Default for HttpConfig {
	fn default() -> Self {
		HttpConfigurator::new().configure()
	}
}

pub struct HttpSubsystemFactory {
	config_fn: Box<dyn FnOnce() -> HttpConfig + Send>,
}

impl HttpSubsystemFactory {
	pub fn new<F>(configurator: F) -> Self
	where
		F: FnOnce(HttpConfigurator) -> HttpConfigurator + Send + 'static,
	{
		Self {
			config_fn: Box::new(move || configurator(HttpConfigurator::new()).configure()),
		}
	}
}

type ResolvedDeps = (StandardEngine, RequestInterceptorChain, ActorSpawner, Clock, Rng, Handle, AuthService);

impl SubsystemFactory for HttpSubsystemFactory {
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let config = (self.config_fn)();

		let (engine, interceptors, spawner, clock, rng, handle, auth_service) =
			Self::resolve_deps(ioc, config.spawner, config.clock, config.rng, config.handle)?;

		let state = Self::build_app_state(
			config.query_timeout,
			config.request_timeout,
			config.connections_max,
			config.client_wait_max,
			config.claim_wait_max,
			config.claim_max_parked,
			spawner,
			engine,
			clock,
			rng,
			interceptors,
			auth_service,
		);

		let subsystem =
			Self::build_subsystem(config.bind_addr.clone(), config.admin_bind_addr.clone(), state, handle)?;

		Ok(Box::new(subsystem))
	}
}

impl HttpSubsystemFactory {
	#[inline]
	#[allow(clippy::too_many_arguments)]
	fn resolve_deps(
		ioc: &IocContainer,
		spawner: Option<ActorSpawner>,
		clock: Option<Clock>,
		rng: Option<Rng>,
		handle: Option<Handle>,
	) -> Result<ResolvedDeps, ValueError> {
		let engine = ioc.resolve::<StandardEngine>()?;
		let interceptors = ioc.resolve::<RequestInterceptorChain>().unwrap_or_default();

		let spawner = match spawner {
			Some(spawner) => spawner,
			None => ioc.resolve::<ActorSpawner>()?,
		};
		let clock = match clock {
			Some(clock) => clock,
			None => ioc.resolve::<Clock>()?,
		};
		let rng = match rng {
			Some(rng) => rng,
			None => ioc.resolve::<Rng>()?,
		};
		let handle = match handle {
			Some(handle) => handle,
			None => ioc.resolve::<Handle>()?,
		};

		let auth_service = ioc.resolve::<AuthService>()?;

		Ok((engine, interceptors, spawner, clock, rng, handle, auth_service))
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	fn build_app_state(
		query_timeout: Duration,
		request_timeout: Duration,
		connections_max: Connections,
		client_wait_max: Duration,
		claim_wait_max: Duration,
		claim_max_parked: usize,
		spawner: ActorSpawner,
		engine: StandardEngine,
		clock: Clock,
		rng: Rng,
		interceptors: RequestInterceptorChain,
		auth_service: AuthService,
	) -> AppState {
		let query_config = StateConfig::new()
			.query_timeout(query_timeout)
			.request_timeout(request_timeout)
			.connections_max(connections_max)
			.client_wait_max(client_wait_max)
			.claim_wait_max(claim_wait_max)
			.claim_max_parked(claim_max_parked);

		AppState::new(spawner, engine, auth_service, query_config, interceptors, clock, rng)
	}

	#[inline]
	fn build_subsystem(
		bind_addr: Option<String>,
		admin_bind_addr: Option<String>,
		state: AppState,
		handle: Handle,
	) -> Result<HttpSubsystem, ValueError> {
		HttpSubsystem::new(bind_addr, admin_bind_addr, state, handle)
	}
}
