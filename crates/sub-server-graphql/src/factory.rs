// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use axum::http::HeaderValue;
use reifydb_auth::service::AuthService;
use reifydb_core::{interface::WithEventBus, util::ioc::IocContainer};
use reifydb_engine_api::{engine::StandardEngine, ephemeral_subscription::EphemeralSubscriptionServiceRef};
use reifydb_model::internal_error;
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{clock::Clock, rng::Rng},
};
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_sub_server::{
	interceptor::RequestInterceptorChain,
	state::{AppState, StateConfig},
};
use reifydb_sub_subscription_ephemeral::{poller::StoreBackedPoller, store::EphemeralSubscriptionStore};
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, server::connections::Connections},
};
use tokio::{runtime::Handle, sync::watch};

use crate::{
	schema::SchemaCache,
	state::{GraphqlLimits, GraphqlServerState},
	subsystem::GraphqlSubsystem,
	ws::sink::GraphqlSubscriptionRegistry,
};

const POLL_BATCH_SIZE: usize = 100;

pub struct GraphqlConfigurator {
	pub(crate) bind_addr: Option<String>,
	pub(crate) connections_max: Connections,
	pub(crate) client_wait_max: Duration,
	pub(crate) query_timeout: Duration,
	pub(crate) limits: GraphqlLimits,
	pub(crate) graphiql: bool,
	pub(crate) origins: Vec<String>,
	pub(crate) keepalive_interval: Duration,
}

impl Default for GraphqlConfigurator {
	fn default() -> Self {
		Self::new()
	}
}

impl GraphqlConfigurator {
	pub fn new() -> Self {
		Self {
			bind_addr: None,
			connections_max: Connections::new(10_000),
			client_wait_max: Duration::from_seconds(30).unwrap(),
			query_timeout: Duration::from_seconds(30).unwrap(),
			limits: GraphqlLimits::default(),
			graphiql: false,
			origins: Vec::new(),
			keepalive_interval: Duration::from_seconds(30).unwrap(),
		}
	}

	pub fn bind_addr(mut self, addr: impl Into<String>) -> Self {
		self.bind_addr = Some(addr.into());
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

	pub fn query_timeout(mut self, timeout: Duration) -> Self {
		self.query_timeout = timeout;
		self
	}

	pub fn query_bytes_max(mut self, max: usize) -> Self {
		self.limits.query_bytes_max = max;
		self
	}

	pub fn depth_max(mut self, max: usize) -> Self {
		self.limits.parse.depth_max = max;
		self
	}

	pub fn reads_max(mut self, max: usize) -> Self {
		self.limits.plan.reads_max = max;
		self
	}

	pub fn rows_max(mut self, max: usize) -> Self {
		self.limits.rows_max = max;
		self
	}

	pub fn answer_bytes_max(mut self, max: usize) -> Self {
		self.limits.answer_bytes_max = max;
		self
	}

	pub fn operations_max(mut self, max: usize) -> Self {
		self.limits.operations_max = max;
		self
	}

	pub fn waiting_rows_max(mut self, max: usize) -> Self {
		self.limits.queue.rows_max = max;
		self
	}

	pub fn waiting_time_max(mut self, max: Duration) -> Self {
		self.limits.queue.wait_max = max;
		self
	}

	pub fn keepalive_interval(mut self, interval: Duration) -> Self {
		self.keepalive_interval = interval;
		self
	}

	pub fn graphiql(mut self, enabled: bool) -> Self {
		self.graphiql = enabled;
		self
	}

	pub fn allow_origin(mut self, origin: impl Into<String>) -> Self {
		self.origins.push(origin.into());
		self
	}
}

pub struct GraphqlSubsystemFactory {
	configure: Box<dyn FnOnce() -> GraphqlConfigurator + Send>,
}

impl GraphqlSubsystemFactory {
	pub fn new<F>(configurator: F) -> Self
	where
		F: FnOnce(GraphqlConfigurator) -> GraphqlConfigurator + Send + 'static,
	{
		Self {
			configure: Box::new(move || configurator(GraphqlConfigurator::new())),
		}
	}
}

impl SubsystemFactory for GraphqlSubsystemFactory {
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let configured = (self.configure)();
		let engine = ioc.resolve::<StandardEngine>()?;
		let schemas = SchemaCache::new();
		engine.event_bus().register(schemas.clone());
		let config = StateConfig::new()
			.query_timeout(configured.query_timeout)
			.connections_max(configured.connections_max)
			.client_wait_max(configured.client_wait_max)
			.keepalive_interval(configured.keepalive_interval);
		let clock = ioc.resolve::<Clock>()?;
		let (shutdown_tx, shutdown) = watch::channel(false);
		let poller = match ioc.resolve::<Arc<EphemeralSubscriptionStore>>() {
			Ok(store) => Some(Arc::new(StoreBackedPoller::new(
				store,
				ioc.resolve::<EphemeralSubscriptionServiceRef>()?,
				POLL_BATCH_SIZE,
			))),
			Err(_) => None,
		};
		let state = GraphqlServerState {
			state: AppState::new(
				ioc.resolve::<ActorSpawner>()?,
				engine,
				ioc.resolve::<AuthService>()?,
				config,
				ioc.resolve::<RequestInterceptorChain>().unwrap_or_default(),
				clock.clone(),
				ioc.resolve::<Rng>()?,
			),
			schemas,
			limits: configured.limits,
			graphiql: configured.graphiql,
			origins: parse_origins(&configured.origins)?,
			registry: Arc::new(GraphqlSubscriptionRegistry::new(clock)),
			shutdown,
		};
		let handle = ioc.resolve::<Handle>()?;
		Ok(Box::new(GraphqlSubsystem::new(configured.bind_addr, state, handle, shutdown_tx, poller)?))
	}
}

fn parse_origins(origins: &[String]) -> Result<Vec<HeaderValue>, ValueError> {
	let parse = |origin: &String| match HeaderValue::from_str(origin) {
		Ok(value) if origin != "*" => Ok(value),
		_ => Err(internal_error!("'{}' is not a web address", origin)),
	};
	origins.iter().map(parse).collect()
}
