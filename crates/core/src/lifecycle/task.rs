// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use crate::lifecycle::{class::LifecycleClass, progress::Progress};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleLane {
	Storage,

	Wal,

	Maintenance,
}

pub trait LifecycleTask: Send + 'static {
	fn name(&self) -> &'static str;

	fn lane(&self) -> LifecycleLane;

	fn interval(&self) -> Duration;

	fn classes(&self) -> &'static [LifecycleClass];

	fn run_slice(&mut self) -> Progress;
}
