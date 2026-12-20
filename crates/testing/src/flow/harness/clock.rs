// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::actor::system::ActorSpawner;

use super::Harness;
use crate::clock::AsSpawner;

impl<O> AsSpawner for Harness<O> {
	fn spawner(&self) -> ActorSpawner {
		AsSpawner::spawner(&self.engine)
	}
}

impl<O> Harness<O> {
	pub fn step_version(&self) -> u64 {
		self.version
	}
}
