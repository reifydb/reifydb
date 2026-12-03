// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use crate::{export_batch_size::ExportBatchSize, queue_size::QueueSize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExporterType {
	Otlp,
}

pub struct OtelConfigurator {
	service_name: String,
	service_version: String,
	exporter_type: ExporterType,
	endpoint: String,
	sample_ratio: f64,
	export_batch_size_max: ExportBatchSize,
	scheduled_delay: Duration,
	queue_size_max: QueueSize,
	export_timeout: Duration,
}

impl Default for OtelConfigurator {
	fn default() -> Self {
		Self::new()
	}
}

impl OtelConfigurator {
	pub fn new() -> Self {
		Self {
			service_name: "reifydb".to_string(),
			service_version: env!("CARGO_PKG_VERSION").to_string(),
			exporter_type: ExporterType::Otlp,
			endpoint: "http://localhost:4317".to_string(),
			sample_ratio: 1.0,
			export_batch_size_max: ExportBatchSize::new(512),
			scheduled_delay: Duration::from_milliseconds(5000).unwrap(),
			queue_size_max: QueueSize::new(2048),
			export_timeout: Duration::from_seconds(30).unwrap(),
		}
	}

	pub fn service_name(mut self, name: impl Into<String>) -> Self {
		self.service_name = name.into();
		self
	}

	pub fn service_version(mut self, version: impl Into<String>) -> Self {
		self.service_version = version.into();
		self
	}

	pub fn exporter_type(mut self, exporter_type: ExporterType) -> Self {
		self.exporter_type = exporter_type;
		self
	}

	pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
		self.endpoint = endpoint.into();
		self
	}

	pub fn sample_ratio(mut self, ratio: f64) -> Self {
		self.sample_ratio = ratio.clamp(0.0, 1.0);
		self
	}

	pub fn export_batch_size_max(mut self, size: ExportBatchSize) -> Self {
		self.export_batch_size_max = size;
		self
	}

	pub fn scheduled_delay(mut self, delay: Duration) -> Self {
		self.scheduled_delay = delay;
		self
	}

	pub fn queue_size_max(mut self, size: QueueSize) -> Self {
		self.queue_size_max = size;
		self
	}

	pub fn export_timeout(mut self, timeout: Duration) -> Self {
		self.export_timeout = timeout;
		self
	}

	pub fn configure(self) -> OtelConfig {
		OtelConfig {
			service_name: self.service_name,
			service_version: self.service_version,
			exporter_type: self.exporter_type,
			endpoint: self.endpoint,
			sample_ratio: self.sample_ratio,
			export_batch_size_max: self.export_batch_size_max,
			scheduled_delay: self.scheduled_delay,
			queue_size_max: self.queue_size_max,
			export_timeout: self.export_timeout,
		}
	}
}

#[derive(Clone, Debug)]
pub struct OtelConfig {
	pub service_name: String,

	pub service_version: String,

	pub exporter_type: ExporterType,

	pub endpoint: String,

	pub sample_ratio: f64,

	pub export_batch_size_max: ExportBatchSize,

	pub scheduled_delay: Duration,

	pub queue_size_max: QueueSize,

	pub export_timeout: Duration,
}

impl Default for OtelConfig {
	fn default() -> Self {
		OtelConfigurator::new().configure()
	}
}
