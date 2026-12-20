// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

pub mod cache;

pub mod context;

pub mod fatal;

pub mod io;

pub mod pool;

pub mod shutdown;

pub mod sleep;

pub mod sync;

#[cfg(not(target_arch = "wasm32"))]
pub mod tls;

pub mod actor;

pub mod version_epoch;

#[cfg(reifydb_dst)]
pub mod testing;

#[cfg(not(reifydb_dst))]
use std::future::Future;
use std::thread;

use crate::{
	actor::system::ActorSystem,
	context::clock::{Clock, MockClock},
	pool::{PoolConfig, Pools},
	shutdown::{Shutdown, ShutdownErrors},
};

#[derive(Clone)]
pub struct RuntimeConfig {
	pub clock: Clock,
	pub rng: context::rng::Rng,
	pub fatal: fatal::FatalConfig,
	pub schedule: Option<u64>,
	#[cfg(not(target_arch = "wasm32"))]
	pub tls: tls::TlsConfig,
}

impl Default for RuntimeConfig {
	fn default() -> Self {
		Self {
			#[cfg(not(reifydb_dst))]
			clock: Clock::Real,
			#[cfg(reifydb_dst)]
			clock: Clock::Mock(MockClock::from_millis(0)),
			rng: context::rng::Rng::default(),
			fatal: fatal::FatalConfig::default(),
			schedule: None,
			#[cfg(not(target_arch = "wasm32"))]
			tls: tls::TlsConfig::default(),
		}
	}
}

impl RuntimeConfig {
	pub fn seeded(mut self, seed: u64) -> Self {
		self.clock = Clock::Mock(MockClock::from_millis(seed));
		self.rng = context::rng::Rng::seeded(seed);
		self
	}

	pub fn fatal(mut self, config: fatal::FatalConfig) -> Self {
		self.fatal = config;
		self
	}

	pub fn clock(mut self, clock: Clock) -> Self {
		self.clock = clock;
		self
	}

	pub fn schedule(mut self, seed: u64) -> Self {
		self.schedule = Some(seed);
		self
	}

	#[cfg(not(target_arch = "wasm32"))]
	pub fn tls(mut self, config: tls::TlsConfig) -> Self {
		self.tls = config;
		self
	}
}

use std::{fmt, sync::Arc};
#[cfg(target_arch = "wasm32")]
use std::{
	pin::Pin,
	task::{Context, Poll},
};

#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use tokio::runtime as tokio_runtime;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use tokio::task::JoinHandle;

#[cfg(target_arch = "wasm32")]
#[derive(Clone, Copy, Debug)]
pub struct WasmHandle;

#[cfg(target_arch = "wasm32")]
pub struct WasmJoinHandle<T> {
	future: LocalBoxFuture<'static, T>,
}

#[cfg(target_arch = "wasm32")]
impl<T> Future for WasmJoinHandle<T> {
	type Output = Result<T, WasmJoinError>;

	fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		match self.future.as_mut().poll(cx) {
			Poll::Ready(v) => Poll::Ready(Ok(v)),
			Poll::Pending => Poll::Pending,
		}
	}
}

#[cfg(target_arch = "wasm32")]
#[derive(Debug)]
pub struct WasmJoinError;

#[cfg(target_arch = "wasm32")]
impl fmt::Display for WasmJoinError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "WASM task failed")
	}
}

#[cfg(target_arch = "wasm32")]
use std::error::Error;

#[cfg(target_arch = "wasm32")]
impl Error for WasmJoinError {}

use reifydb_value::error::ValueError;

use crate::actor::system::ActorSpawner;

pub struct Runtime {
	system: ActorSystem,
	pools: Pools,
	clock: Clock,
	rng: context::rng::Rng,
}

impl Runtime {
	pub fn from_config(config: RuntimeConfig, pools: PoolConfig) -> Self {
		let pools = Pools::new(pools);
		let system = ActorSystem::new(pools.clone(), config.clock.clone());
		#[cfg(reifydb_dst)]
		if let Some(seed) = config.schedule {
			system.seed_schedule(seed);
		}

		Self {
			system,
			pools,
			clock: config.clock,
			rng: config.rng,
		}
	}

	pub fn handle(&self) -> RuntimeHandle {
		RuntimeHandle {
			system: self.system.clone(),
			pools: self.pools.clone(),
			clock: self.clock.clone(),
			rng: self.rng.clone(),
		}
	}

	pub fn actor_system(&self) -> ActorSystem {
		self.system.clone()
	}

	pub fn spawner(&self) -> ActorSpawner {
		self.system.spawner()
	}

	pub fn clock(&self) -> &Clock {
		&self.clock
	}

	pub fn rng(&self) -> &context::rng::Rng {
		&self.rng
	}

	#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
	pub fn sleeper(&self) -> Arc<dyn sleep::Sleeper> {
		Arc::new(sleep::SchedulerSleeper::new(&self.system))
	}

	#[cfg(all(reifydb_target = "wasm", not(reifydb_dst)))]
	pub fn sleeper(&self) -> Arc<dyn sleep::Sleeper> {
		Arc::new(sleep::TimerSleeper)
	}

	#[cfg(all(reifydb_target = "wasi", not(reifydb_dst)))]
	pub fn sleeper(&self) -> Arc<dyn sleep::Sleeper> {
		Arc::new(sleep::TimerSleeper::new(self.clock.clone()))
	}

	#[cfg(any(reifydb_dst, all(reifydb_loom, not(reifydb_single_threaded))))]
	pub fn sleeper(&self) -> Arc<dyn sleep::Sleeper> {
		Arc::new(sleep::ClockSleeper::new(self.clock.clone()))
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn task_spawner(&self) -> context::spawner::Spawner {
		context::spawner::Spawner::host(self.pools.handle())
	}

	#[cfg(not(all(reifydb_target = "host", not(reifydb_dst))))]
	pub fn task_spawner(&self) -> context::spawner::Spawner {
		context::spawner::Spawner::inline()
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn tokio(&self) -> tokio_runtime::Handle {
		self.pools.handle()
	}

	#[cfg(target_arch = "wasm32")]
	pub fn tokio(&self) -> WasmHandle {
		WasmHandle
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
	where
		F: Future + Send + 'static,
		F::Output: Send + 'static,
	{
		self.pools.spawn(future)
	}

	#[cfg(target_arch = "wasm32")]
	pub fn spawn<F>(&self, future: F) -> WasmJoinHandle<F::Output>
	where
		F: Future + 'static,
		F::Output: 'static,
	{
		WasmJoinHandle {
			future: Box::pin(future),
		}
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn block_on<F>(&self, future: F) -> F::Output
	where
		F: Future,
	{
		self.pools.block_on(future)
	}

	#[cfg(target_arch = "wasm32")]
	pub fn block_on<F>(&self, _future: F) -> F::Output
	where
		F: Future,
	{
		unimplemented!("block_on not supported in WASM - use async execution instead")
	}
}

impl Shutdown for Runtime {
	fn shutdown(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("runtime");
		self.system.shutdown();
		if let Err(err) = self.system.join() {
			errors.fail("actor system", err);
		}
		self.pools.shutdown();
		errors.finish()
	}
}

impl Drop for Runtime {
	fn drop(&mut self) {
		if let Err(err) = self.shutdown() {
			if thread::panicking() {
				eprintln!("runtime shutdown failed during unwind: {err}");
			} else {
				panic!("runtime shutdown failed: {err}");
			}
		}
	}
}

impl fmt::Debug for Runtime {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("Runtime").finish_non_exhaustive()
	}
}

#[derive(Clone)]
pub struct RuntimeHandle {
	system: ActorSystem,
	pools: Pools,
	clock: Clock,
	rng: context::rng::Rng,
}

impl RuntimeHandle {
	pub fn actor_system(&self) -> ActorSystem {
		self.system.clone()
	}

	pub fn spawner(&self) -> ActorSpawner {
		self.system.spawner()
	}

	pub fn pools(&self) -> Pools {
		self.pools.clone()
	}

	pub fn clock(&self) -> &Clock {
		&self.clock
	}

	pub fn rng(&self) -> &context::rng::Rng {
		&self.rng
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn task_spawner(&self) -> context::spawner::Spawner {
		context::spawner::Spawner::host(self.pools.handle())
	}

	#[cfg(not(all(reifydb_target = "host", not(reifydb_dst))))]
	pub fn task_spawner(&self) -> context::spawner::Spawner {
		context::spawner::Spawner::inline()
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn tokio(&self) -> tokio_runtime::Handle {
		self.pools.handle()
	}

	#[cfg(target_arch = "wasm32")]
	pub fn tokio(&self) -> WasmHandle {
		WasmHandle
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
	where
		F: Future + Send + 'static,
		F::Output: Send + 'static,
	{
		self.pools.spawn(future)
	}

	#[cfg(target_arch = "wasm32")]
	pub fn spawn<F>(&self, future: F) -> WasmJoinHandle<F::Output>
	where
		F: Future + 'static,
		F::Output: 'static,
	{
		WasmJoinHandle {
			future: Box::pin(future),
		}
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn block_on<F>(&self, future: F) -> F::Output
	where
		F: Future,
	{
		self.pools.block_on(future)
	}

	#[cfg(target_arch = "wasm32")]
	pub fn block_on<F>(&self, _future: F) -> F::Output
	where
		F: Future,
	{
		unimplemented!("block_on not supported in WASM - use async execution instead")
	}
}

impl fmt::Debug for RuntimeHandle {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("RuntimeHandle").finish_non_exhaustive()
	}
}

#[cfg(all(test, not(reifydb_single_threaded), not(reifydb_loom)))]
mod tests;
