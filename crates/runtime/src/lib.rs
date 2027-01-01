// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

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

pub mod config;

#[cfg(reifydb_dst)]
pub mod testing;

#[cfg(not(reifydb_dst))]
use std::future::Future;
use std::{fmt, sync::Arc, thread};
#[cfg(target_arch = "wasm32")]
use std::{
	pin::Pin,
	task::{Context, Poll},
};

use config::RuntimeConfig;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use tokio::runtime as tokio_runtime;
#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use tokio::task::JoinHandle;

use crate::{
	actor::system::ActorSystem,
	context::clock::{Clock, MockClock},
	pool::{PoolConfig, Pools},
	shutdown::{Shutdown, ShutdownErrors},
};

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
	pub fn from_config<K>(config: RuntimeConfig<K>, pools: PoolConfig) -> Self {
		#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
		let pools = match config.test_pool {
			Some(threads) => Pools::shared(pools, threads),
			None => Pools::new(pools),
		};
		#[cfg(any(reifydb_single_threaded, reifydb_dst, reifydb_loom))]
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

	pub fn without_threads<K>(config: RuntimeConfig<K>, clock: MockClock) -> Self {
		#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
		{
			let system = ActorSystem::without_threads(clock.clone());
			Self {
				pools: system.pools(),
				system,
				clock: Clock::Mock(clock),
				rng: config.rng,
			}
		}
		#[cfg(any(reifydb_single_threaded, reifydb_loom))]
		Self::from_config(config.clock(Clock::Mock(clock)), PoolConfig::default())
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
