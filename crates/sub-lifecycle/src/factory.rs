// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	lifecycle::{
		coverage::LifecycleCoverage,
		gate::{Gated, LifecycleStartupGate},
		registry::LifecycleRegistry,
	},
	util::ioc::IocContainer,
};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	default,
	interface::{
		catalog::config::{ConfigKey, GetConfig},
		lifecycle::LifecycleTrigger,
	},
	lifecycle::{
		class::LifecycleClass, event_time::EventTimeReader, metrics::LifecycleMetrics, task::LifecycleTask,
	},
};
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSpawner},
	sync::waiter::WaiterHandle,
	version_epoch::EpochSampling,
};
use reifydb_store_multi::{MultiStore, store::StandardMultiStore};
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_transaction_api::interceptor::interceptors::Interceptors;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_value::byte_size::ByteSize;
use reifydb_value::{
	epoch::{BUCKET_WIDTH, EpochSpan},
	error::ValueError,
	value::duration::Duration,
};
use tracing::info;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::store::{flush::PersistentFlushTask, pressure::FlushPressureTask};
use crate::{
	actor::{LifecycleActor, LifecycleMessage},
	expire::{
		evictor::ExpireTask,
		watermark::{EventTimeHook, EventTimeWatermarks},
	},
	gc::{
		catalog::CatalogTrimTask,
		dropped::DroppedStorageTask,
		epoch::durable::{EpochLogTask, hydrate},
		historical::actor::HistoricalGcTask,
	},
	plane::{LifecyclePlane, horizon::history_horizon, measured::Measured},
	queue::{expire::QueueExpireTask, lease_timeout::QueueLeaseTimeoutTask},
	store::{checkpoint::CommitLogCheckpointTask, merge::CommitMergeTask},
	subsystem::LifecycleSubsystem,
};

const NO_FLUSH_ENGINE: &str = "store has no flush engine";

#[cfg(not(reifydb_dst))]
const RUN_ALL_TIMEOUT: Duration = Duration::from_seconds_const(30);

fn wait_all(
	spawner: &ActorSpawner,
	actor_refs: &[ActorRef<LifecycleMessage>],
	message: fn(Arc<WaiterHandle>) -> LifecycleMessage,
) {
	let waiters: Vec<Arc<WaiterHandle>> = actor_refs
		.iter()
		.filter_map(|actor_ref| {
			let waiter = Arc::new(WaiterHandle::new());
			actor_ref.send_blocking(message(waiter.clone())).ok().map(|_| waiter)
		})
		.collect();
	await_answers(spawner, waiters);
}

#[cfg(not(reifydb_dst))]
fn await_answers(_spawner: &ActorSpawner, waiters: Vec<Arc<WaiterHandle>>) {
	for waiter in waiters {
		assert!(
			waiter.wait_timeout(RUN_ALL_TIMEOUT),
			"a lifecycle task did not answer within {RUN_ALL_TIMEOUT:?}"
		);
	}
}

#[cfg(reifydb_dst)]
fn await_answers(spawner: &ActorSpawner, waiters: Vec<Arc<WaiterHandle>>) {
	spawner.system().run_until_idle_or_panic();
	for waiter in waiters {
		assert!(
			waiter.wait_timeout(Duration::from_seconds_const(0)),
			"a lifecycle task did not answer once every actor was idle"
		);
	}
}

fn run_all(spawner: &ActorSpawner, actor_refs: &[ActorRef<LifecycleMessage>]) {
	wait_all(spawner, actor_refs, |waiter| LifecycleMessage::RunToExhaustion {
		waiter,
	});
}

fn settle(spawner: &ActorSpawner, actor_refs: &[ActorRef<LifecycleMessage>]) {
	wait_all(spawner, actor_refs, |waiter| LifecycleMessage::Settle {
		waiter,
	});
}

pub struct LifecycleSubsystemFactory;

impl Default for LifecycleSubsystemFactory {
	fn default() -> Self {
		Self
	}
}

impl SubsystemFactory for LifecycleSubsystemFactory {
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let engine = ioc.resolve::<StandardEngine>()?;
		let spawner = ioc.resolve::<ActorSpawner>()?;
		let registry = ioc.resolve::<LifecycleRegistry>()?;
		let coverage = ioc.try_resolve::<LifecycleCoverage>().unwrap_or_default();

		let store = match ioc.resolve::<MultiStore>()? {
			MultiStore::Standard(store) => store,
		};
		let catalog = engine.catalog();

		let plane = LifecyclePlane::for_engine(&engine, ioc.resolve::<LifecycleMetrics>()?);
		store.set_flush_floor(plane.flush_floor(engine.clock().clone()));

		let gate = LifecycleStartupGate::arm(
			engine.clock().clone(),
			catalog.get_config_duration(ConfigKey::LifecycleStartupDelay),
		);

		let bucket = catalog.get_config_duration(ConfigKey::EpochBucketInterval);
		let bucket_seconds = bucket.to_std().as_secs();
		assert!(
			bucket_seconds >= BUCKET_WIDTH.seconds(),
			"EpochBucketInterval is {bucket}, below the {}s epoch resolution: it would truncate to zero \
			 and silently disable coarse compaction, so the sample map would bound by count instead of \
			 by the history horizon",
			BUCKET_WIDTH.seconds()
		);
		let sampling = EpochSampling {
			coarse_bucket: EpochSpan::new(bucket_seconds),
			..EpochSampling::default()
		};
		engine.version_epoch().set_sampling(sampling);
		info!(
			bucket = %bucket,
			coverage_days = sampling.guaranteed_coverage().seconds() / (24 * 60 * 60),
			"version epoch sampling applied"
		);

		let watermarks = EventTimeWatermarks::default();
		let hook = watermarks.clone();
		engine.add_interceptor_factory(Arc::new(move |interceptors: &mut Interceptors| {
			interceptors.post_commit.add(Arc::new(EventTimeHook::new(hook.clone())));
		}));
		watermarks.hydrate(&engine)?;
		ioc.register_service::<Arc<dyn EventTimeReader>>(Arc::new(watermarks.clone()));

		let horizon = history_horizon(&catalog);
		let samples = hydrate(&engine, horizon)?;
		info!(samples, horizon = %horizon, "version epoch hydrated");

		registry.register(Box::new(Measured::new(
			EpochLogTask::new(engine.clone(), gate.clone()),
			plane.clone(),
		)));
		registry.register(Box::new(Measured::new(
			Gated::new(ExpireTask::silent(engine.clone(), plane.clone(), watermarks.clone()), gate.clone()),
			plane.clone(),
		)));
		let config: Arc<dyn GetConfig> = Arc::new(catalog.clone());

		if let Some(flush) = persistent_flush(&store, &config, &plane, &engine) {
			registry.register(flush);
			if let Some(pressure) = flush_pressure(&store, &config, &plane) {
				registry.register(pressure);
			}
		} else {
			coverage.absent(LifecycleClass::PersistentFlush, NO_FLUSH_ENGINE);
			let checkpoint = store
				.wal_checkpoint()
				.expect("a store without a flush engine still needs its commit log checkpoint");
			registry.register(Box::new(Measured::new(
				CommitLogCheckpointTask::new(
					checkpoint,
					default::store::commit_log_checkpoint_interval(),
				),
				plane.clone(),
			)));
		}

		registry.register(Box::new(Measured::new(
			QueueLeaseTimeoutTask::new(
				engine.clone(),
				plane.clone(),
				engine.clock().clone(),
				config.clone(),
			),
			plane.clone(),
		)));

		registry.register(Box::new(Measured::new(
			Gated::new(
				QueueExpireTask::new(
					engine.clone(),
					plane.clone(),
					engine.clock().clone(),
					config.clone(),
				),
				gate.clone(),
			),
			plane.clone(),
		)));

		registry.register(Box::new(Measured::new(
			CommitMergeTask::new(store.clone(), config.clone()),
			plane.clone(),
		)));

		registry.register(Box::new(Measured::new(
			HistoricalGcTask::new(store.clone(), plane.clone(), engine.clock().clone(), config.clone()),
			plane.clone(),
		)));

		registry.register(Box::new(Measured::new(
			DroppedStorageTask::new(engine.clone(), store, plane.clone(), config.clone()),
			plane.clone(),
		)));

		registry.register(Box::new(Measured::new(
			CatalogTrimTask::new(engine.clone(), plane.clone(), config),
			plane.clone(),
		)));

		let tasks = registry.take();
		let task_names: Vec<&'static str> = tasks.iter().map(|task| task.name()).collect();
		for task in &tasks {
			for class in task.classes() {
				coverage.cover(*class, task.name());
			}
		}
		let handles: Vec<_> = tasks
			.into_iter()
			.map(|task| {
				let name = format!("lifecycle-{}", task.name());
				LifecycleActor::spawn(&spawner, &name, task)
			})
			.collect();
		let actor_refs: Vec<ActorRef<LifecycleMessage>> =
			handles.iter().map(|handle| handle.actor_ref().clone()).collect();
		let settle_refs = actor_refs.clone();
		let run_spawner = spawner.clone();
		let settle_spawner = spawner.clone();
		ioc.register_service::<LifecycleTrigger>(LifecycleTrigger::new(
			move || run_all(&run_spawner, &actor_refs),
			move || settle(&settle_spawner, &settle_refs),
		));

		Ok(Box::new(LifecycleSubsystem::new(handles, task_names, coverage, plane, engine, watermarks)))
	}
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
fn persistent_flush(
	store: &StandardMultiStore,
	config: &Arc<dyn GetConfig>,
	plane: &LifecyclePlane,
	engine: &StandardEngine,
) -> Option<Box<dyn LifecycleTask>> {
	let flush_engine = store.flush_engine()?;
	Some(Box::new(Measured::new(
		PersistentFlushTask::new(
			flush_engine,
			config.clone(),
			plane.clone(),
			engine.clock().clone(),
			engine.catalog().get_config_duration(ConfigKey::MultiFlushInterval),
		),
		plane.clone(),
	)))
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
fn flush_pressure(
	store: &StandardMultiStore,
	config: &Arc<dyn GetConfig>,
	plane: &LifecyclePlane,
) -> Option<Box<dyn LifecycleTask>> {
	let limit = ByteSize::from_bytes(config.get_config_uint64(ConfigKey::MultiBufferBytes));
	let task = FlushPressureTask::new(store.flush_engine()?, config.clone(), limit);
	Some(Box::new(Measured::new(task, plane.clone())))
}

#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
fn flush_pressure(
	_store: &StandardMultiStore,
	_config: &Arc<dyn GetConfig>,
	_plane: &LifecyclePlane,
) -> Option<Box<dyn LifecycleTask>> {
	None
}

#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
fn persistent_flush(
	_store: &StandardMultiStore,
	_config: &Arc<dyn GetConfig>,
	_plane: &LifecyclePlane,
	_engine: &StandardEngine,
) -> Option<Box<dyn LifecycleTask>> {
	None
}
