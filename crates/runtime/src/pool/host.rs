// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_types)]

use std::{future::Future, sync::Arc, time::Duration};

use reifydb_value::reifydb_assertions;
use tokio::{
	runtime::{self, Handle, Runtime},
	task::JoinHandle,
};

use super::{PoolConfig, WORKER_STACK_BYTES};
#[cfg(not(reifydb_loom))]
use crate::pool::{actor_pool::Schedule, manual::ManualQueue};
use crate::{
	context::spawner::TaskError,
	pool::{actor_pool::ActorPool, compute::ComputePool, task::TaskPool},
	sync::mutex::Mutex,
};

struct PoolsInner {
	actors: ActorPool,
	task: TaskPool,
	compute: ComputePool,
	tokio_handle: Option<Handle>,
	tokio: Mutex<Option<Runtime>>,
	#[cfg(not(reifydb_loom))]
	manual: Option<Arc<ManualQueue>>,
}

impl PoolsInner {
	fn take_tokio(&self) -> Option<Runtime> {
		self.tokio.lock().take()
	}
}

impl Drop for PoolsInner {
	fn drop(&mut self) {
		if let Some(rt) = self.take_tokio() {
			if runtime::Handle::try_current().is_err() {
				rt.shutdown_timeout(Duration::from_secs(5));
			} else {
				rt.shutdown_background();
			}
		}
		self.actors.shutdown();
		self.task.shutdown();
	}
}

#[derive(Clone)]
pub struct Pools {
	inner: Arc<PoolsInner>,
}

impl Default for Pools {
	fn default() -> Self {
		Self::new(PoolConfig::default())
	}
}

impl Pools {
	#[cfg(not(reifydb_loom))]
	pub fn without_threads() -> Self {
		let queue = Arc::new(ManualQueue::new());
		Self {
			inner: Arc::new(PoolsInner {
				actors: ActorPool::manual(Arc::clone(&queue)),
				task: TaskPool::manual(Arc::clone(&queue)),
				compute: ComputePool::without_threads(),
				tokio_handle: None,
				tokio: Mutex::new(None),
				manual: Some(queue),
			}),
		}
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn manual_queue(&self) -> Option<&Arc<ManualQueue>> {
		self.inner.manual.as_ref()
	}

	#[cfg(not(reifydb_loom))]
	pub fn shared(config: PoolConfig, threads: usize) -> Self {
		let actors = ActorPool::shared(&config, threads);
		let task = TaskPool::shared(config.task_threads, actors.signal());
		let (tokio_handle, tokio) = Self::build_async_runtime(config.async_threads);

		Self {
			inner: Arc::new(PoolsInner {
				actors,
				task,
				compute: ComputePool::without_threads(),
				tokio_handle,
				tokio,
				manual: None,
			}),
		}
	}

	pub fn new(config: PoolConfig) -> Self {
		let actors = ActorPool::new(&config);
		let task = TaskPool::new(config.task_threads, "task");
		let compute = ComputePool::new(config.compute_threads, "compute");
		let (tokio_handle, tokio) = Self::build_async_runtime(config.async_threads);

		Self {
			inner: Arc::new(PoolsInner {
				actors,
				task,
				compute,
				tokio_handle,
				tokio,
				#[cfg(not(reifydb_loom))]
				manual: None,
			}),
		}
	}

	#[inline]
	fn build_async_runtime(threads: usize) -> (Option<Handle>, Mutex<Option<Runtime>>) {
		let (tokio_handle, tokio) = if threads > 0 {
			let rt = runtime::Builder::new_multi_thread()
				.worker_threads(threads)
				.thread_name("async")
				.thread_stack_size(WORKER_STACK_BYTES)
				.enable_all()
				.build()
				.expect("failed to build tokio runtime");
			let handle = rt.handle().clone();
			(Some(handle), Mutex::new(Some(rt)))
		} else {
			(None, Mutex::new(None))
		};

		reifydb_assertions! {
			let handle_present = tokio_handle.is_some();
			let runtime_present = tokio.lock().is_some();
			assert!(
				handle_present == runtime_present,
				"async handle/runtime presence must agree (handle_present={handle_present}, runtime_present={runtime_present}); \
				 a handle without its runtime makes tokio_handle() dispatch onto a runtime that Drop never shuts down \
				 (thread leak), and a runtime without a handle makes spawn()/block_on() panic \
				 via the expect in tokio_handle()"
			);
		}

		(tokio_handle, tokio)
	}

	pub fn shutdown(&self) {
		if let Some(rt) = self.inner.take_tokio() {
			if runtime::Handle::try_current().is_err() {
				rt.shutdown_timeout(Duration::from_secs(5));
			} else {
				rt.shutdown_background();
			}
		}
		self.inner.actors.shutdown();
		self.inner.task.shutdown();
		#[cfg(not(reifydb_loom))]
		if let Some(queue) = &self.inner.manual {
			queue.close();
		}
	}

	pub fn spawn_task(&self, job: impl FnOnce() + Send + 'static) -> Result<(), TaskError> {
		self.inner.task.spawn(job)
	}

	pub fn task_thread_count(&self) -> usize {
		self.inner.task.thread_count()
	}

	pub fn compute(&self) -> &ComputePool {
		&self.inner.compute
	}

	pub fn compute_thread_count(&self) -> usize {
		self.inner.compute.thread_count()
	}

	pub fn subscription_thread_count(&self) -> usize {
		self.inner.actors.subscription().thread_count()
	}

	pub fn maintenance_thread_count(&self) -> usize {
		self.inner.actors.maintenance().thread_count()
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn actor_pool(&self) -> &ActorPool {
		&self.inner.actors
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn task_injector(&self) -> Schedule {
		self.inner.task.schedule()
	}

	fn tokio_handle(&self) -> Handle {
		self.inner.tokio_handle.clone().expect("no tokio runtime configured (async_threads = 0)")
	}

	pub fn handle(&self) -> Handle {
		self.tokio_handle()
	}

	pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
	where
		F: Future + Send + 'static,
		F::Output: Send + 'static,
	{
		self.tokio_handle().spawn(future)
	}

	pub fn block_on<F>(&self, future: F) -> F::Output
	where
		F: Future,
	{
		self.tokio_handle().block_on(future)
	}
}
