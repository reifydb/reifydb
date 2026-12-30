// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{event::EventBus, metrics::registry::MetricsRegistry, util::ioc::IocContainer};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::interface::catalog::{
	config::{ConfigKey, GetConfig},
	id::object::NamespaceId,
};
use reifydb_profiler::{
	event::{ProfilerScopeBatchEvent, ProfilerScopeClosedEvent},
	intern::DimInterner,
	sink::ProfilerSink,
};
use reifydb_runtime::{actor::system::ActorSpawner, context::clock::Clock, sync::rwlock::RwLock};
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_value::error::ValueError;

use super::{
	accumulator::ProfilerAccumulator,
	actor::{ProfilerCollectorActor, ProfilerMessage},
	builder::ProfilerConfigurator,
	instruments::ProfilerInstruments,
	listener::{ProfilerScopeBatchListener, ProfilerScopeClosedListener},
	sink::EventBusSink,
	subsystem::{ProfilerCollector, ProfilerSubsystem},
};
use crate::framework::{
	current::{CurrentCache, CurrentVTable},
	spec::{MetricsDomain, Surface},
};

type Configurator = Box<dyn FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send>;

pub struct ProfilerSubsystemFactory {
	subsystem: Option<ProfilerSubsystem>,
	configurator: Option<Configurator>,
}

impl ProfilerSubsystemFactory {
	pub fn new() -> Self {
		Self {
			subsystem: None,
			configurator: None,
		}
	}

	pub fn with_configurator<F>(configurator: F) -> Self
	where
		F: FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static,
	{
		Self {
			subsystem: None,
			configurator: Some(Box::new(configurator)),
		}
	}

	pub fn with_subsystem(subsystem: ProfilerSubsystem) -> Self {
		Self {
			subsystem: Some(subsystem),
			configurator: None,
		}
	}

	#[inline]
	fn build_subsystem(
		configurator: Option<Configurator>,
		ioc: &IocContainer,
	) -> Result<ProfilerSubsystem, ValueError> {
		let cfg = match configurator {
			Some(f) => f(ProfilerConfigurator::new()),
			None => ProfilerConfigurator::default(),
		};

		let interner = Arc::new(DimInterner::new());
		let instruments = Arc::new(ProfilerInstruments::new());
		let accumulator = Arc::new(RwLock::new(ProfilerAccumulator::new(
			cfg.accumulator_capacity,
			Arc::new(ProfilerInstruments::new()),
		)));
		let log_window = Arc::new(RwLock::new(ProfilerAccumulator::new(
			cfg.accumulator_capacity,
			Arc::new(ProfilerInstruments::new()),
		)));
		let event_bus = ioc.resolve::<EventBus>()?;
		let clock = ioc.resolve::<Clock>()?;

		let collector = {
			let spawner = ioc.resolve::<ActorSpawner>()?;
			let actor = ProfilerCollectorActor::new(
				Arc::clone(&accumulator),
				Arc::clone(&log_window),
				Arc::clone(&interner),
				Arc::clone(&instruments),
				cfg.accumulator_capacity,
				clock.clone(),
			);
			let collector = ProfilerCollector::spawn(&spawner, actor);

			event_bus.register::<ProfilerScopeClosedEvent, _>(ProfilerScopeClosedListener::new(
				collector.actor_ref().clone(),
				collector.scope(),
			));
			event_bus.register::<ProfilerScopeBatchEvent, _>(ProfilerScopeBatchListener::new(
				collector.actor_ref().clone(),
				collector.scope(),
			));
			Some(collector)
		};

		let sink: Arc<dyn ProfilerSink> = Arc::new(EventBusSink::new(event_bus, Arc::clone(&instruments)));

		Ok(ProfilerSubsystem::new(
			cfg.categories,
			interner,
			log_window,
			instruments,
			sink,
			clock.clone(),
			collector,
		))
	}
}

impl Default for ProfilerSubsystemFactory {
	fn default() -> Self {
		Self::new()
	}
}

impl SubsystemFactory for ProfilerSubsystemFactory {
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let engine = ioc.resolve::<StandardEngine>()?;
		let spec = MetricsDomain::ProfilerSpans.spec();
		let current_cache = CurrentCache::new(spec.columns(Surface::Current))?;
		let total_cache = CurrentCache::new(spec.columns(Surface::Total))?;

		let subsystem = match self.subsystem {
			Some(subsystem) => subsystem,
			None => Self::build_subsystem(self.configurator, ioc)?,
		};

		let registry = ioc.resolve::<MetricsRegistry>()?;
		subsystem.instruments().register_into(&registry);

		if let Some(collector) = subsystem.collector() {
			let interval = engine.catalog().get_config_duration(ConfigKey::MetricsSampleInterval);
			let snapshot_interval =
				engine.catalog().get_config_duration_opt(ConfigKey::MetricsSnapshotInterval);
			let _ = collector.send(ProfilerMessage::Wire {
				current_cache: current_cache.clone(),
				total_cache: total_cache.clone(),
				interval,
				snapshot_interval,
				engine: engine.clone(),
			});
		}

		engine.register_virtual_table(
			NamespaceId::SYSTEM_METRIC_PROFILER_SPAN,
			"current",
			CurrentVTable::new(current_cache),
		)?;
		engine.register_virtual_table(
			NamespaceId::SYSTEM_METRIC_PROFILER_SPAN,
			"total",
			CurrentVTable::new(total_cache),
		)?;

		Ok(Box::new(subsystem))
	}
}
