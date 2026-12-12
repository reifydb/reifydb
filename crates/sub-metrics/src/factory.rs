// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	actors::metrics::MetricsMessage,
	event::{
		EventBus,
		lifecycle::VersionEpochSampledEvent,
		metric::{MultiCommittedEvent, MultiSweptEvent, RequestExecutedEvent},
	},
	interface::{
		catalog::config::{ConfigKey, GetConfig},
		metrics::MetricsTrigger,
	},
	internal,
	lifecycle::metrics::LifecycleMetrics,
	marker::LatencyConsumer,
	metrics::registry::MetricsRegistry,
	util::ioc::IocContainer,
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::{
	actor::{
		mailbox::ActorRef,
		system::{ActorHandle, ActorSpawner},
	},
	context::{clock::Clock, transaction::TransactionContext},
	sync::waiter::WaiterHandle,
};
use reifydb_store_multi::MultiStore;
use reifydb_store_operator::store::OperatorStore;
use reifydb_store_single::SingleStore;
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_value::{error, error::ValueError, value::duration::Duration};

use crate::{
	accumulator::StatementMetricsAccumulator,
	actor::MetricsFlushActor,
	domains::{
		epoch::EpochGauge,
		runtime::{SampleReader, collect::Collectors},
		store::StoreReader,
	},
	framework::{spec::MetricsDomain, surfaces::MetricsSurfaces},
	listener::{
		MultiCommittedListener, MultiSweptListener, RequestMetricsEventListener, VersionEpochSampledListener,
	},
	sampler::{MetricsSamplerActor, SamplerMessage},
	subsystem::MetricsSubsystem,
};

const FLUSH_TIMEOUT: Duration = Duration::from_seconds_const(30);

fn flush(event_bus: &EventBus, actor_ref: &ActorRef<MetricsMessage>) {
	event_bus.wait_for_completion();
	let waiter = Arc::new(WaiterHandle::new());
	if actor_ref
		.send_blocking(MetricsMessage::Flush {
			waiter: waiter.clone(),
		})
		.is_err()
	{
		return;
	}
	assert!(waiter.wait_timeout(FLUSH_TIMEOUT), "the metrics flush did not finish within {FLUSH_TIMEOUT:?}");
}

pub struct MetricsSubsystemFactory;

impl MetricsSubsystemFactory {
	pub fn new() -> Self {
		Self
	}
}

impl Default for MetricsSubsystemFactory {
	fn default() -> Self {
		Self::new()
	}
}

impl SubsystemFactory for MetricsSubsystemFactory {
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let engine = ioc.resolve::<StandardEngine>()?;
		let registry = ioc.resolve::<MetricsRegistry>()?;
		let clock = ioc.resolve::<Clock>()?;
		let spawner = ioc.resolve::<ActorSpawner>()?;
		let multi_store = ioc.resolve::<MultiStore>()?;
		let single_store = ioc.resolve::<SingleStore>()?;
		let operator_store = ioc.resolve::<OperatorStore>()?;
		let lifecycle_metrics = ioc.resolve::<LifecycleMetrics>()?;
		ioc.register_service(LatencyConsumer);

		let collectors = Collectors {
			engine: engine.clone(),
			registry,
		};

		let epoch_gauge = Arc::new(EpochGauge::default());

		let scope = spawner.scope();
		let sampler = Self::wire_sampler(
			&engine,
			&scope,
			&clock,
			&collectors,
			&multi_store,
			&single_store,
			&operator_store,
			&lifecycle_metrics,
			epoch_gauge.clone(),
		)?;
		ioc.register_service(sampler.actor_ref().clone());
		let flush = Self::wire_accounting(ioc, &engine, &scope, epoch_gauge, sampler.actor_ref().clone())?;

		let store_reader = StoreReader::new(multi_store, single_store, operator_store);

		Ok(Box::new(MetricsSubsystem::new(SampleReader::new(collectors), store_reader, scope, sampler, flush)))
	}
}

impl MetricsSubsystemFactory {
	#[inline]
	#[allow(clippy::too_many_arguments)]
	fn wire_sampler(
		engine: &StandardEngine,
		spawner: &ActorSpawner,
		clock: &Clock,
		collectors: &Collectors,
		multi_store: &MultiStore,
		single_store: &SingleStore,
		operator_store: &OperatorStore,
		lifecycle_metrics: &LifecycleMetrics,
		epoch_gauge: Arc<EpochGauge>,
	) -> Result<ActorHandle<SamplerMessage>, ValueError> {
		let surfaces = Arc::new(MetricsSurfaces::build(MetricsDomain::ALL.map(MetricsDomain::spec))?);
		surfaces.register_all(engine)?;
		let interval = engine.catalog().get_config_duration(ConfigKey::MetricsSampleInterval);
		let snapshot_interval = engine.catalog().get_config_duration_opt(ConfigKey::MetricsSnapshotInterval);
		if let Some(snapshot) = snapshot_interval
			&& snapshot < interval
		{
			return Err(error!(internal!(
				"METRICS_SNAPSHOT_INTERVAL ({:?}) must not be shorter than METRICS_SAMPLE_INTERVAL ({:?}); a shorter snapshot cadence would append duplicate readings between rolls",
				snapshot,
				interval
			)));
		}
		let actor = MetricsSamplerActor::new(
			collectors.clone(),
			multi_store.clone(),
			single_store.clone(),
			operator_store.clone(),
			lifecycle_metrics.clone(),
			epoch_gauge,
			surfaces,
			clock.clone(),
			interval,
			snapshot_interval,
		);
		Ok(spawner.spawn_coordination("metrics-sampler", actor))
	}

	#[inline]
	fn wire_accounting(
		ioc: &IocContainer,
		engine: &StandardEngine,
		spawner: &ActorSpawner,
		epoch_gauge: Arc<EpochGauge>,
		sampler: ActorRef<SamplerMessage>,
	) -> Result<ActorHandle<MetricsMessage>, ValueError> {
		let accumulator = ioc
			.try_resolve::<Arc<StatementMetricsAccumulator>>()
			.unwrap_or_else(|| Arc::new(StatementMetricsAccumulator::new()));

		let event_bus = ioc.resolve::<EventBus>()?;
		let single_store = ioc.resolve::<SingleStore>()?;
		let multi_store = ioc.resolve::<MultiStore>()?;

		let clock = ioc.resolve::<Clock>()?;
		let actor = MetricsFlushActor::new(
			Arc::new(TransactionContext::system(engine.runtime_context().clone())),
			accumulator,
			event_bus.clone(),
			single_store,
			multi_store,
		)
		.with_drain(engine.clone(), clock)
		.with_config(Arc::new(engine.catalog()) as Arc<dyn GetConfig>)
		.with_epoch_gauge(epoch_gauge)
		.with_sampler(sampler);

		let handle = spawner.spawn_coordination("metrics-flush", actor);
		ioc.register_service(handle.actor_ref().clone());
		let flush_ref = handle.actor_ref().clone();
		let flush_bus = event_bus.clone();
		ioc.register_service::<MetricsTrigger>(MetricsTrigger::new(move || flush(&flush_bus, &flush_ref)));
		Self::register_listeners(&event_bus, handle.actor_ref().clone());

		Ok(handle)
	}

	#[inline]
	fn register_listeners(event_bus: &EventBus, actor_ref: ActorRef<MetricsMessage>) {
		event_bus.register::<RequestExecutedEvent, _>(RequestMetricsEventListener::new(actor_ref.clone()));
		event_bus.register::<MultiCommittedEvent, _>(MultiCommittedListener::new(actor_ref.clone()));
		event_bus.register::<MultiSweptEvent, _>(MultiSweptListener::new(actor_ref.clone()));
		event_bus.register::<VersionEpochSampledEvent, _>(VersionEpochSampledListener::new(actor_ref));
	}
}
