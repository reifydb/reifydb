// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_dst)]
pub mod dst;

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
pub mod host;

#[cfg(all(reifydb_loom, not(reifydb_single_threaded)))]
pub mod loom;

mod testing;

#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
pub mod wasm;

#[cfg(reifydb_dst)]
pub use dst::{ActorHandle, ActorSpawner, ActorSystem, JoinError};
#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
pub use host::{ActorHandle, ActorSpawner, ActorSystem, JoinError};
#[cfg(all(reifydb_loom, not(reifydb_single_threaded)))]
pub use loom::{ActorHandle, ActorSpawner, ActorSystem, JoinError};
pub use testing::TestingSystem;
#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
pub use wasm::{ActorHandle, ActorSpawner, ActorSystem, JoinError};

#[derive(Debug, Clone, Default)]
pub struct ActorConfig {
	pub mailbox_capacity: Option<usize>,
	pub batch_size: Option<usize>,
}

impl ActorConfig {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn mailbox_capacity(mut self, capacity: usize) -> Self {
		self.mailbox_capacity = Some(capacity);
		self
	}

	pub fn batch_size(mut self, size: usize) -> Self {
		self.batch_size = Some(size);
		self
	}
}
