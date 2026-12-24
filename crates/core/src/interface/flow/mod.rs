// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::interface::catalog::{flow::FlowId, object::ObjectId};

#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OperatorCapability {
	Insert = 1 << 0,
	Update = 1 << 1,
	Delete = 1 << 2,
	Expire = 1 << 5,
}

impl OperatorCapability {
	pub const STANDARD: &'static [OperatorCapability] =
		&[OperatorCapability::Insert, OperatorCapability::Update, OperatorCapability::Delete];

	pub const ALL: &'static [OperatorCapability] = &[
		OperatorCapability::Insert,
		OperatorCapability::Update,
		OperatorCapability::Delete,
		OperatorCapability::Expire,
	];

	pub const fn bit(self) -> u32 {
		self as u32
	}
}

pub fn to_bitmask(caps: &[OperatorCapability]) -> u32 {
	let mut mask = 0;
	for cap in caps {
		mask |= cap.bit();
	}
	mask
}

pub fn from_bitmask(mask: u32) -> Vec<OperatorCapability> {
	OperatorCapability::ALL.iter().copied().filter(|cap| mask & cap.bit() != 0).collect()
}

#[derive(Debug, Clone)]
pub struct FlowPositionRow {
	pub flow_id: FlowId,

	pub object_id: ObjectId,

	pub lag: u64,

	pub outstanding: u64,
}

#[derive(Clone)]
pub struct FlowPositionSampler {
	fetch: Arc<dyn Fn() -> Vec<FlowPositionRow> + Send + Sync>,
}

impl FlowPositionSampler {
	pub fn new<F>(fetch: F) -> Self
	where
		F: Fn() -> Vec<FlowPositionRow> + Send + Sync + 'static,
	{
		Self {
			fetch: Arc::new(fetch),
		}
	}

	pub fn all(&self) -> Vec<FlowPositionRow> {
		(self.fetch)()
	}
}

#[derive(Clone)]
pub struct FlowTickSampler {
	fetch: Arc<dyn Fn() -> Vec<(FlowId, u64)> + Send + Sync>,
}

impl FlowTickSampler {
	pub fn new<F>(fetch: F) -> Self
	where
		F: Fn() -> Vec<(FlowId, u64)> + Send + Sync + 'static,
	{
		Self {
			fetch: Arc::new(fetch),
		}
	}

	pub fn all(&self) -> Vec<(FlowId, u64)> {
		(self.fetch)()
	}
}

#[derive(Clone)]
pub struct FlowUnreadSampler {
	fetch: Arc<dyn Fn() -> Vec<FlowId> + Send + Sync>,
}

impl FlowUnreadSampler {
	pub fn new<F>(fetch: F) -> Self
	where
		F: Fn() -> Vec<FlowId> + Send + Sync + 'static,
	{
		Self {
			fetch: Arc::new(fetch),
		}
	}

	pub fn all(&self) -> Vec<FlowId> {
		(self.fetch)()
	}
}

#[derive(Clone)]
pub struct FlowWakeTrigger {
	wake: Arc<dyn Fn() + Send + Sync>,
	tick: Arc<dyn Fn() + Send + Sync>,
}

impl FlowWakeTrigger {
	pub fn new<W, T>(wake: W, tick: T) -> Self
	where
		W: Fn() + Send + Sync + 'static,
		T: Fn() + Send + Sync + 'static,
	{
		Self {
			wake: Arc::new(wake),
			tick: Arc::new(tick),
		}
	}

	pub fn wake_all(&self) {
		(self.wake)()
	}

	pub fn tick_all(&self) {
		(self.tick)()
	}
}

#[derive(Debug, Clone)]
pub struct FlowUnitRow {
	pub flow_id: FlowId,

	pub unit: FlowId,
}

#[derive(Clone)]
pub struct FlowUnitSampler {
	fetch: Arc<dyn Fn() -> Vec<FlowUnitRow> + Send + Sync>,
}

impl FlowUnitSampler {
	pub fn new<F>(fetch: F) -> Self
	where
		F: Fn() -> Vec<FlowUnitRow> + Send + Sync + 'static,
	{
		Self {
			fetch: Arc::new(fetch),
		}
	}

	pub fn all(&self) -> Vec<FlowUnitRow> {
		(self.fetch)()
	}
}

#[cfg(test)]
mod tests;
