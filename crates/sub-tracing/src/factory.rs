// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::util::ioc::IocContainer;
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_transaction_api::interceptor::builder::InterceptorBuilder;
use reifydb_value::error::ValueError;

use crate::builder::TracingConfigurator;

pub struct TracingSubsystemFactory {
	configurator: Option<Box<dyn FnOnce(TracingConfigurator) -> TracingConfigurator + Send>>,
}

impl TracingSubsystemFactory {
	pub fn new() -> Self {
		Self {
			configurator: None,
		}
	}

	pub fn with_configurator<F>(configurator: F) -> Self
	where
		F: FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static,
	{
		Self {
			configurator: Some(Box::new(configurator)),
		}
	}
}

impl Default for TracingSubsystemFactory {
	fn default() -> Self {
		Self::new()
	}
}

impl SubsystemFactory for TracingSubsystemFactory {
	fn provide_interceptors(&self, builder: InterceptorBuilder, _ioc: &IocContainer) -> InterceptorBuilder {
		builder
	}

	fn create(self: Box<Self>, _ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let configurator = if let Some(configure_fn) = self.configurator {
			configure_fn(TracingConfigurator::new())
		} else {
			TracingConfigurator::default()
		};
		Ok(Box::new(configurator.configure()))
	}
}
