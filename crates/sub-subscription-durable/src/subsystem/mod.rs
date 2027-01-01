// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod inspect;

use std::{
	any::Any,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use reifydb_core::util::ioc::IocContainer;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::interface::{
	catalog::durable_subscription::DurableSubscriptionInspectorRef,
	version::{ComponentType, HasVersion, SystemVersion},
};
use reifydb_runtime::shutdown::Shutdown;
use reifydb_sub_api::subsystem::{HealthStatus, Subsystem, SubsystemFactory};
use reifydb_value::error::ValueError;

use self::inspect::DurableSubscriptionInspectorImpl;
use crate::consumer::DurableSubscriptionConsumers;

pub struct DurableSubscriptionSubsystem {
	consumers: DurableSubscriptionConsumers,
	running: AtomicBool,
}

impl Shutdown for DurableSubscriptionSubsystem {
	fn shutdown(&self) -> Result<(), ValueError> {
		if self.running.compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire).is_err() {
			return Ok(());
		}
		self.consumers.close_all();
		#[cfg(not(reifydb_single_threaded))]
		self.consumers.join_callbacks()?;
		Ok(())
	}
}

impl Subsystem for DurableSubscriptionSubsystem {
	fn name(&self) -> &'static str {
		"durable_subscription"
	}

	fn is_running(&self) -> bool {
		self.running.load(Ordering::Acquire)
	}

	fn health_status(&self) -> HealthStatus {
		if self.is_running() {
			HealthStatus::Healthy
		} else {
			HealthStatus::Unknown
		}
	}

	fn as_any(&self) -> &dyn Any {
		self
	}
}

impl HasVersion for DurableSubscriptionSubsystem {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Durable subscription subsystem".to_string(),
			r#type: ComponentType::Subsystem,
		}
	}
}

pub struct DurableSubscriptionSubsystemFactory;

impl SubsystemFactory for DurableSubscriptionSubsystemFactory {
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let engine = ioc.resolve::<StandardEngine>()?;
		let consumers = DurableSubscriptionConsumers::new(engine);
		ioc.register_service::<DurableSubscriptionConsumers>(consumers.clone());

		let inspector: DurableSubscriptionInspectorRef = Arc::new(DurableSubscriptionInspectorImpl {
			consumers: consumers.clone(),
		});
		ioc.register_service::<DurableSubscriptionInspectorRef>(inspector);

		Ok(Box::new(DurableSubscriptionSubsystem {
			consumers,
			running: AtomicBool::new(true),
		}))
	}
}
