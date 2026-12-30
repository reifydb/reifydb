// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread,
	thread::sleep,
};

use libc::{SIGHUP, SIGINT, SIGQUIT, SIGTERM, c_int, sighandler_t, signal};
use reifydb_auth::service::AuthService;
use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::result_set::ResultSet;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_runtime::{
	Runtime, RuntimeHandle,
	actor::{mailbox::ActorRef, system::ActorSpawner},
	context::clock::Clock,
	pool::Pools,
	shutdown::Shutdown,
	sync::mutex::Mutex,
};
use reifydb_sub_api::subsystem::HealthStatus;
#[cfg(feature = "sub_flow")]
use reifydb_sub_flow::subsystem::FlowSubsystem;
#[cfg(all(feature = "sub_server_graphql", not(reifydb_single_threaded)))]
use reifydb_sub_server_graphql::subsystem::GraphqlSubsystem;
#[cfg(all(feature = "sub_server_grpc", not(reifydb_single_threaded)))]
use reifydb_sub_server_grpc::subsystem::GrpcSubsystem;
#[cfg(all(feature = "sub_server_http", not(reifydb_single_threaded)))]
use reifydb_sub_server_http::subsystem::HttpSubsystem;
#[cfg(all(feature = "sub_server_ws", not(reifydb_single_threaded)))]
use reifydb_sub_server_ws::subsystem::WsSubsystem;
#[cfg(not(reifydb_single_threaded))]
use reifydb_sub_task::{handle::TaskHandle, subsystem::TaskSubsystem};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::{info, instrument, warn};

use crate::{
	health::{ComponentHealth, HealthMonitor},
	progress::Progress,
	session::Session,
	subsystem::Subsystems,
};

#[cfg(feature = "sub_flow")]
mod durable_consume;
pub(crate) mod ephemeral_subscribe;
mod shutdown;

type StopHook = Box<dyn FnOnce() -> Result<(), ValueError> + Send>;

pub struct Database {
	engine: StandardEngine,
	auth_service: AuthService,
	subsystems: Subsystems,
	health_monitor: Arc<HealthMonitor>,
	spawner: ActorSpawner,
	clock: Clock,
	runtime: RuntimeHandle,
	running: bool,
	fast_shutdown: bool,
	owned_runtime: Option<Runtime>,
	stop_hooks: Mutex<Vec<StopHook>>,
}

impl Database {
	#[cfg(feature = "sub_flow")]
	pub fn sub_flow(&self) -> Option<&FlowSubsystem> {
		self.subsystem::<FlowSubsystem>()
	}

	#[cfg(all(feature = "sub_server_graphql", not(reifydb_single_threaded)))]
	pub fn sub_server_graphql(&self) -> Option<&GraphqlSubsystem> {
		self.subsystem::<GraphqlSubsystem>()
	}

	#[cfg(all(feature = "sub_server_grpc", not(reifydb_single_threaded)))]
	pub fn sub_server_grpc(&self) -> Option<&GrpcSubsystem> {
		self.subsystem::<GrpcSubsystem>()
	}

	#[cfg(all(feature = "sub_server_http", not(reifydb_single_threaded)))]
	pub fn sub_server_http(&self) -> Option<&HttpSubsystem> {
		self.subsystem::<HttpSubsystem>()
	}

	#[cfg(all(feature = "sub_server_ws", not(reifydb_single_threaded)))]
	pub fn sub_server_ws(&self) -> Option<&WsSubsystem> {
		self.subsystem::<WsSubsystem>()
	}

	#[cfg(not(reifydb_single_threaded))]
	pub fn task_handle(&self) -> Option<TaskHandle> {
		self.subsystem::<TaskSubsystem>().and_then(|subsystem| subsystem.handle())
	}
}

impl Database {
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn new(
		engine: StandardEngine,
		auth_service: AuthService,
		subsystem_manager: Subsystems,
		health_monitor: Arc<HealthMonitor>,
		spawner: ActorSpawner,
		clock: Clock,
		runtime: RuntimeHandle,
		owned_runtime: Runtime,
	) -> Self {
		Self {
			engine,
			auth_service,
			subsystems: subsystem_manager,
			health_monitor,
			spawner,
			clock,
			runtime,
			running: true,
			fast_shutdown: false,
			owned_runtime: Some(owned_runtime),
			stop_hooks: Mutex::new(Vec::new()),
		}
	}

	pub(crate) fn fast_shutdown_on_drop(mut self, v: bool) -> Self {
		self.fast_shutdown = v;
		self
	}

	pub fn engine(&self) -> &StandardEngine {
		&self.engine
	}

	pub fn catalog(&self) -> Catalog {
		self.engine.catalog()
	}

	pub fn progress(&self) -> Progress<'_> {
		Progress::new(self)
	}

	/// `None` unless an actor for `M` was registered during engine construction.
	pub fn actor<M: 'static>(&self) -> Option<ActorRef<M>>
	where
		ActorRef<M>: Send + Sync,
	{
		self.engine.actor::<M>()
	}

	pub fn auth_service(&self) -> &AuthService {
		&self.auth_service
	}

	pub fn clock(&self) -> &Clock {
		&self.clock
	}

	pub fn pools(&self) -> Pools {
		self.spawner.pools()
	}

	/// The spawner every subsystem was built from, so `settle` can reach the one actor system
	/// that owns them.
	#[cfg(reifydb_dst)]
	pub fn spawner(&self) -> &ActorSpawner {
		&self.spawner
	}

	pub fn runtime(&self) -> &RuntimeHandle {
		&self.runtime
	}

	pub fn is_running(&self) -> bool {
		self.running
	}

	pub fn subsystem_count(&self) -> usize {
		self.subsystems.subsystem_count()
	}

	pub fn on_stop<F>(&self, hook: F)
	where
		F: FnOnce() -> Result<(), ValueError> + Send + 'static,
	{
		assert!(self.running, "a stop hook was added to a stopped database");
		self.stop_hooks.lock().push(Box::new(hook));
	}

	#[instrument(name = "api::database::stop", level = "info", skip(self))]
	pub fn stop(&mut self) -> Result<(), ValueError> {
		self.shutdown_internal(!self.fast_shutdown)
	}

	#[instrument(name = "api::database::stop_fast", level = "info", skip(self))]
	pub fn stop_fast(&mut self) -> Result<(), ValueError> {
		self.shutdown_internal(false)
	}

	pub fn health_status(&self) -> HealthStatus {
		self.health_monitor.get_system_health()
	}

	pub fn get_all_component_health(&self) -> HashMap<String, ComponentHealth> {
		self.health_monitor.get_all_health()
	}

	pub fn get_subsystem_names(&self) -> Vec<String> {
		self.subsystems.get_subsystem_names()
	}

	pub fn subsystem<S: 'static>(&self) -> Option<&S> {
		self.subsystems.get::<S>()
	}

	/// Admits DDL, DML and queries.
	pub fn admin_as_root(&self, rql: &str, params: impl Into<Params>) -> Result<Vec<ResultSet>, ValueError> {
		let r = self.engine.admin_as(IdentityId::root(), rql, params.into());
		match r.error {
			Some(e) => Err(e),
			None => Ok(r.result_sets),
		}
	}

	/// Admits DML and queries, not DDL.
	pub fn command_as_root(&self, rql: &str, params: impl Into<Params>) -> Result<Vec<ResultSet>, ValueError> {
		let r = self.engine.command_as(IdentityId::root(), rql, params.into());
		match r.error {
			Some(e) => Err(e),
			None => Ok(r.result_sets),
		}
	}

	/// Read-only; rejects DDL and DML.
	pub fn query_as_root(&self, rql: &str, params: impl Into<Params>) -> Result<Vec<ResultSet>, ValueError> {
		let r = self.engine.query_as(IdentityId::root(), rql, params.into());
		match r.error {
			Some(e) => Err(e),
			None => Ok(r.result_sets),
		}
	}

	/// Admits DDL, DML and queries.
	pub fn admin_as(
		&self,
		identity: IdentityId,
		rql: &str,
		params: impl Into<Params>,
	) -> Result<Vec<ResultSet>, ValueError> {
		let r = self.engine.admin_as(identity, rql, params.into());
		match r.error {
			Some(e) => Err(e),
			None => Ok(r.result_sets),
		}
	}

	/// Admits DML and queries, not DDL.
	pub fn command_as(
		&self,
		identity: IdentityId,
		rql: &str,
		params: impl Into<Params>,
	) -> Result<Vec<ResultSet>, ValueError> {
		let r = self.engine.command_as(identity, rql, params.into());
		match r.error {
			Some(e) => Err(e),
			None => Ok(r.result_sets),
		}
	}

	/// Read-only; rejects DDL and DML.
	pub fn query_as(
		&self,
		identity: IdentityId,
		rql: &str,
		params: impl Into<Params>,
	) -> Result<Vec<ResultSet>, ValueError> {
		let r = self.engine.query_as(identity, rql, params.into());
		match r.error {
			Some(e) => Err(e),
			None => Ok(r.result_sets),
		}
	}

	pub fn await_signal(&self) -> Result<(), ValueError> {
		self.await_signal_with_shutdown(|| Ok(()))
	}

	pub fn await_signal_with_shutdown<F>(&self, on_shutdown: F) -> Result<(), ValueError>
	where
		F: FnOnce() -> Result<(), ValueError>,
	{
		static RUNNING: AtomicBool = AtomicBool::new(true);
		static SIGNAL_RECEIVED: AtomicBool = AtomicBool::new(false);

		extern "C" fn handle_signal(_sig: c_int) {
			// SAFETY: runs in signal context, where only async-signal-safe operations are
			// permitted; atomic stores qualify.
			RUNNING.store(false, Ordering::SeqCst);
			SIGNAL_RECEIVED.store(true, Ordering::SeqCst);
		}

		// SAFETY: `handle_signal` is an `extern "C" fn(c_int)` matching `sighandler_t` with
		// 'static lifetime, and touches only static atomics, so it is valid in signal context.
		unsafe {
			signal(SIGINT, handle_signal as *const () as sighandler_t);
			signal(SIGTERM, handle_signal as *const () as sighandler_t);
			signal(SIGQUIT, handle_signal as *const () as sighandler_t);
			signal(SIGHUP, handle_signal as *const () as sighandler_t);
		}

		info!("Waiting for termination signal...");
		while RUNNING.load(Ordering::SeqCst) {
			sleep(Duration::from_milliseconds(100).unwrap().to_std());

			// Log the signal reception outside the signal handler
			if SIGNAL_RECEIVED.load(Ordering::SeqCst) {
				info!("Received termination signal, initiating shutdown...");
				break;
			}
		}

		on_shutdown()?;

		Ok(())
	}

	pub fn start_and_await_signal(&mut self) -> Result<(), ValueError> {
		self.start_and_await_signal_with_shutdown(|| Ok(()))
	}

	pub fn start_and_await_signal_with_shutdown<F>(&mut self, on_shutdown: F) -> Result<(), ValueError>
	where
		F: FnOnce() -> Result<(), ValueError>,
	{
		info!("Database running, waiting for termination signal...");

		self.await_signal()?;

		info!("Signal received, running shutdown handler...");
		on_shutdown()?;

		info!("Shutdown handler completed, shutting down database...");
		self.stop()?;

		Ok(())
	}
}

impl Drop for Database {
	fn drop(&mut self) {
		let stopped = if self.running {
			warn!("System being dropped while running, attempting graceful shutdown");
			self.shutdown_internal(!self.fast_shutdown)
		} else {
			Ok(())
		};
		if let Err(err) = stopped.and(self.engine.shutdown()) {
			if thread::panicking() {
				eprintln!("database shutdown failed during unwind: {err}");
			} else {
				panic!("database shutdown failed: {err}");
			}
		}
	}
}

impl Database {
	pub fn session(&self, identity: IdentityId) -> Session {
		Session::trusted(self.engine.clone(), identity)
	}

	pub fn root_session(&self) -> Session {
		Session::trusted(self.engine.clone(), IdentityId::root())
	}
}
