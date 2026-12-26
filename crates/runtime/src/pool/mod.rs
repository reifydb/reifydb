// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
pub(crate) mod actor_pool;

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
pub mod compute;

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
mod host;

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
pub(crate) mod manual;

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
pub(crate) mod task;

#[cfg(any(reifydb_single_threaded, reifydb_dst))]
mod wasm;

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
pub use host::Pools;
#[cfg(any(reifydb_single_threaded, reifydb_dst))]
pub use wasm::Pools;

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
pub(crate) const WORKER_STACK_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct PoolConfig {
	pub signal_threads: usize,

	pub storage_threads: usize,

	pub relief_threads: usize,

	pub flow_threads: usize,

	pub subscription_threads: usize,

	pub maintenance_threads: usize,

	pub task_threads: usize,

	pub compute_threads: usize,

	pub async_threads: usize,
}

impl Default for PoolConfig {
	fn default() -> Self {
		Self {
			signal_threads: 2,
			storage_threads: 6,
			relief_threads: 1,
			flow_threads: 2,
			subscription_threads: 2,
			maintenance_threads: 1,
			task_threads: 2,
			compute_threads: 2,
			async_threads: 1,
		}
	}
}

impl PoolConfig {
	pub fn sync_only() -> Self {
		Self {
			signal_threads: 1,
			storage_threads: 1,
			relief_threads: 1,
			flow_threads: 1,
			subscription_threads: 1,
			maintenance_threads: 1,
			task_threads: 1,
			compute_threads: 1,
			async_threads: 0,
		}
	}
}
