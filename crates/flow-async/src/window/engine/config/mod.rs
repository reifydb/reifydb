// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod due_batch;

use due_batch::DueBatch;

use crate::window::{
	engine::KeyspaceFamily,
	span::{SlotSpan, WindowAnchor},
};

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

pub struct TumblingCarryConfig<S: WindowAnchor> {
	base: WindowEngineConfig,
	immutable: Option<SlotSpan<S>>,
	idle_forget: Option<SlotSpan<S>>,
	seals: bool,
}

impl<S: WindowAnchor> TumblingCarryConfig<S> {
	pub fn builder(base: WindowEngineConfig) -> TumblingCarryConfigBuilder<S> {
		TumblingCarryConfigBuilder::new(base)
	}

	pub fn base(&self) -> WindowEngineConfig {
		self.base.clone()
	}

	pub fn immutable(&self) -> Option<SlotSpan<S>> {
		self.immutable
	}

	pub fn idle_forget(&self) -> Option<SlotSpan<S>> {
		self.idle_forget
	}

	pub fn seals(&self) -> bool {
		self.seals
	}
}

pub struct TumblingCarryConfigBuilder<S: WindowAnchor> {
	base: WindowEngineConfig,
	immutable: Option<SlotSpan<S>>,
	idle_forget: Option<SlotSpan<S>>,
	seals: bool,
}

impl<S: WindowAnchor> TumblingCarryConfigBuilder<S> {
	fn new(base: WindowEngineConfig) -> Self {
		Self {
			base,
			immutable: None,
			idle_forget: None,
			seals: false,
		}
	}

	pub fn immutable(mut self, immutable: Option<SlotSpan<S>>) -> Self {
		self.immutable = immutable;
		self
	}

	pub fn idle_forget(mut self, idle_forget: Option<SlotSpan<S>>) -> Self {
		self.idle_forget = idle_forget;
		self
	}

	pub fn seals(mut self, seals: bool) -> Self {
		self.seals = seals;
		self
	}

	pub fn build(self) -> TumblingCarryConfig<S> {
		TumblingCarryConfig {
			base: self.base,
			immutable: self.immutable,
			idle_forget: self.idle_forget,
			seals: self.seals,
		}
	}
}

#[cfg(test)]
mod tests;
