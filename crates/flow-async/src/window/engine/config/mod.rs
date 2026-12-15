// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod due_batch;

use due_batch::DueBatch;

use crate::window::engine::KeyspaceFamily;

#[derive(Clone)]
pub struct WindowEngineConfig {
	due_batch: usize,
	family: KeyspaceFamily,
}

impl WindowEngineConfig {
	pub fn builder() -> WindowEngineConfigBuilder {
		WindowEngineConfigBuilder::new()
	}

	pub fn due_batch(&self) -> usize {
		self.due_batch
	}

	pub fn family(&self) -> KeyspaceFamily {
		self.family
	}
}

pub struct WindowEngineConfigBuilder {
	due_batch: usize,
	family: KeyspaceFamily,
}

impl WindowEngineConfigBuilder {
	fn new() -> Self {
		Self {
			due_batch: DueBatch::DEFAULT.windows(),
			family: KeyspaceFamily::Host,
		}
	}

	pub fn due_batch(mut self, batch: usize) -> Self {
		self.due_batch = batch;
		self
	}

	pub fn family(mut self, family: KeyspaceFamily) -> Self {
		self.family = family;
		self
	}

	pub fn build(self) -> WindowEngineConfig {
		WindowEngineConfig {
			due_batch: self.due_batch,
			family: self.family,
		}
	}
}

#[cfg(test)]
mod tests;
