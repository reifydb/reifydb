// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::any::Any;

use reifydb_core::util::ioc::IocContainer;
use reifydb_model::interface::version::HasVersion;
use reifydb_runtime::shutdown::Shutdown;
use reifydb_transaction_api::interceptor::builder::InterceptorBuilder;
use reifydb_value::error::ValueError;

pub trait Subsystem: Any + HasVersion + Shutdown + Send + Sync {
	fn name(&self) -> &'static str;

	fn is_running(&self) -> bool;

	fn health_status(&self) -> HealthStatus;

	fn as_any(&self) -> &dyn Any;
}

pub trait SubsystemFactory: Send {
	fn provide_interceptors(&self, builder: InterceptorBuilder, _ioc: &IocContainer) -> InterceptorBuilder {
		builder
	}

	fn publish_catalog(&self, _ioc: &IocContainer) -> Result<(), ValueError> {
		Ok(())
	}

	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError>;
}

#[derive(Debug, Clone, PartialEq)]
pub enum HealthStatus {
	Healthy,
	Warning {
		description: String,
	},
	Degraded {
		description: String,
	},
	Failed {
		description: String,
	},
	Unknown,
}

impl HealthStatus {
	pub fn is_failed(&self) -> bool {
		matches!(self, HealthStatus::Failed { .. })
	}

	pub fn description(&self) -> &str {
		match self {
			HealthStatus::Healthy => "Healthy",
			HealthStatus::Warning {
				description: message,
			} => message,
			HealthStatus::Degraded {
				description: message,
			} => message,
			HealthStatus::Failed {
				description: message,
			} => message,
			HealthStatus::Unknown => "Unknown",
		}
	}
}
