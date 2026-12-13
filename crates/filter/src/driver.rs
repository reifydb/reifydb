// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::error::ValueError;

use crate::{
	adaptive::{AdaptiveKeyFilter, RebuildHandle},
	config::FilterConfig,
	size::FilterSize,
	source::KeyFilterSource,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverProgress {
	Idle,
	Started,
	Scanning,
	Committed,
}

pub struct RebuildDriver {
	filter: Arc<AdaptiveKeyFilter>,
	source: Box<dyn KeyFilterSource>,
	size: Arc<dyn FilterSize>,
	config: FilterConfig,
	rebuild: Option<RebuildHandle>,
}

impl RebuildDriver {
	pub fn new(
		filter: Arc<AdaptiveKeyFilter>,
		source: Box<dyn KeyFilterSource>,
		size: Arc<dyn FilterSize>,
		config: FilterConfig,
	) -> Self {
		Self {
			filter,
			source,
			size,
			config,
			rebuild: None,
		}
	}

	pub fn name(&self) -> &'static str {
		self.source.name()
	}

	pub fn step(&mut self) -> Result<DriverProgress, ValueError> {
		match self.rebuild.take() {
			Some(handle) => self.scan(handle),
			None => Ok(self.evaluate()),
		}
	}

	fn evaluate(&mut self) -> DriverProgress {
		if !self.filter.is_enabled() || self.filter.metrics().fill_ratio > self.config.fill_trigger {
			return self.begin();
		}
		DriverProgress::Idle
	}

	fn begin(&mut self) -> DriverProgress {
		self.rebuild = Some(self.filter.begin_rebuild(self.size.size_keys().keys()));
		self.source.restart();
		DriverProgress::Started
	}

	fn scan(&mut self, handle: RebuildHandle) -> Result<DriverProgress, ValueError> {
		let slice = self.source.next_slice(self.config.scan_budget)?;
		handle.feed(&slice.hashes);
		if slice.exhausted {
			self.filter.commit_rebuild(handle);
			return Ok(DriverProgress::Committed);
		}
		self.rebuild = Some(handle);
		Ok(DriverProgress::Scanning)
	}
}
