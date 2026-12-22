// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sub_api::subsystem::SubsystemFactory;
#[cfg(feature = "sub_flow")]
use reifydb_sub_flow::builder::FlowConfigurator;
#[cfg(feature = "sub_metric_profiler")]
use reifydb_sub_metrics::profiler::builder::ProfilerConfigurator;
#[cfg(feature = "sub_tracing")]
use reifydb_sub_tracing::builder::TracingConfigurator;

pub trait WithSubsystem: Sized {
	#[cfg(feature = "sub_tracing")]
	fn with_tracing<F>(self, configurator: F) -> Self
	where
		F: FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static;

	#[cfg(feature = "sub_flow")]
	fn with_flow<F>(self, configurator: F) -> Self
	where
		F: FnOnce(FlowConfigurator) -> FlowConfigurator + Send + 'static;

	#[cfg(feature = "sub_flow")]
	fn without_flow(self) -> Self;

	#[cfg(feature = "sub_metric_profiler")]
	fn with_profiler<F>(self, configurator: F) -> Self
	where
		F: FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static;

	fn with_subsystem(self, factory: Box<dyn SubsystemFactory>) -> Self;
}
