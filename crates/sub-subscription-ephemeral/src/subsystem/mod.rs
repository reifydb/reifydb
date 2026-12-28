// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod inspect;
pub(crate) mod service;

pub(crate) mod registration;

use std::{
	any::Any,
	collections::HashMap,
	sync::{
		Arc, OnceLock,
		atomic::{AtomicBool, Ordering},
	},
};

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	commit::{
		loader::{CommitLoader, CommitLoaderHandle, CommitLoaderMetrics},
		queue::{CommitQueue, EphemeralSubscriptionQueuePosition},
	},
	event::catalog::{AccessChangedEvent, CatalogChangedEvent},
	interface::WithEventBus,
	metrics::registry::MetricsRegistry,
	util::ioc::IocContainer,
};
use reifydb_engine::{engine::StandardEngine, ephemeral_subscription::EphemeralSubscriptionServiceRef};
use reifydb_flow_async::{
	engine::FlowEngineInner,
	operator::{metrics::OperatorMetricsRegistry, provider::EmptyOperatorProvider},
	transaction::substrate::FlowSubstrate,
};
use reifydb_model::{
	commit::position::ReaderPosition,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			ephemeral_subscription::EphemeralSubscriptionInspectorRef,
		},
		ephemeral_subscription::EphemeralSubscriptionPositionSampler,
		version::{ComponentType, HasVersion, SystemVersion},
	},
};
use reifydb_runtime::{
	actor::{
		mailbox::ActorRef,
		system::{ActorHandle, ActorSpawner},
	},
	context::{RuntimeContext, clock::Clock},
	shutdown::{Shutdown, ShutdownErrors},
	sync::{mutex::Mutex, rwlock::RwLock},
};
use reifydb_sub_api::subsystem::{HealthStatus, Subsystem, SubsystemFactory};
use reifydb_transaction::{
	interceptor::builder::InterceptorBuilder,
	wal::{CommitWal, WalCommitLog},
};
use reifydb_value::error::ValueError;
use reifydb_wal::lsn::Lsn;

use self::{
	inspect::EphemeralSubscriptionInspectorImpl,
	service::{EphemeralSubscriptionServiceImpl, EphemeralSubscriptionState},
};
use crate::{
	consumer::EphemeralSubscriptionCommitLogConsumer,
	delivery::DeliveryBuffer,
	position::compute_ephemeral_subscription_positions,
	reader::{EphemeralSubscriptionReader, EphemeralSubscriptionReaderMessage},
	reset::{ResetListener, Resets},
	store::{EphemeralSubscriptionStore, store_capacity::StoreCapacity},
	tracker::{
		EphemeralSubscribedObjects, EphemeralSubscriptionPositionTracker, EphemeralSubscriptionSourceTracker,
	},
	worker::{EphemeralSubscriptionWorkerActor, EphemeralSubscriptionWorkerMessage, worker_name},
};

const EPHEMERAL_SUBSCRIPTION_READER: &str = "ephemeral_subscription";

fn released_lsn(wal: &CommitWal) -> Lsn {
	let cursors = wal.cursors().unwrap_or_else(|err| {
		panic!("commit log cursors could not be read for the subscription reader: {err}")
	});
	cursors.appended.unwrap_or(Lsn::new(0))
}

pub struct EphemeralSubscriptionSubsystem {
	reader: Mutex<Option<ActorHandle<EphemeralSubscriptionReaderMessage>>>,
	state: Arc<EphemeralSubscriptionState>,
	running: AtomicBool,
	_worker_handles: Mutex<Vec<ActorHandle<EphemeralSubscriptionWorkerMessage>>>,
	_loader_handle: CommitLoaderHandle,
}

impl EphemeralSubscriptionSubsystem {
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		engine: StandardEngine,
		queue: CommitQueue,
		queue_position: EphemeralSubscriptionQueuePosition,
		store: Arc<EphemeralSubscriptionStore>,
		_runtime_context: RuntimeContext,
		consumer_position: ReaderPosition,
		source_tracker: EphemeralSubscriptionSourceTracker,
		position_tracker: EphemeralSubscriptionPositionTracker,
		loader_metrics: CommitLoaderMetrics,
	) -> Result<Self, ValueError> {
		let catalog = engine.catalog();
		let multi = engine.multi_owned();
		let spawner = engine.spawner();

		let delivery = Arc::new(DeliveryBuffer::new(store.clone()));

		let num_workers = Self::resolve_worker_count(&catalog, &spawner);
		let (workers, worker_handles) =
			Self::spawn_worker_pool(&engine, &catalog, &store, &delivery, &spawner, num_workers);

		let subscribed = EphemeralSubscribedObjects::new();
		let state = Arc::new(EphemeralSubscriptionState {
			store: store.clone(),
			workers: workers.clone(),
			ephemeral_subscription_flows: RwLock::new(HashMap::new()),
			multi,
			position_tracker: position_tracker.clone(),
			subscribed: subscribed.clone(),
			spawner: spawner.clone(),
			resets: Resets::default(),
		});
		let resets = ResetListener {
			state: Arc::downgrade(&state),
			catalog,
		};
		engine.event_bus().register::<CatalogChangedEvent, _>(resets.clone());
		engine.event_bus().register::<AccessChangedEvent, _>(resets);

		let commit_log_consumer = EphemeralSubscriptionCommitLogConsumer::new(
			engine.clone(),
			workers,
			source_tracker,
			position_tracker,
			store.clone(),
			delivery,
			subscribed,
		);

		let EphemeralSubscriptionQueuePosition(queue_position) = queue_position;
		let start = engine.current_version()?;
		let wal = engine.multi().wal().clone();
		let start_lsn = released_lsn(&wal);
		let loader_handle = spawner.spawn_subscription(
			"sub-subscription-ephemeral-loader",
			CommitLoader::new(
				Arc::new(WalCommitLog::new(wal, EPHEMERAL_SUBSCRIPTION_READER)),
				loader_metrics,
			),
		);
		let reader_ref = Arc::new(OnceLock::<ActorRef<EphemeralSubscriptionReaderMessage>>::new());
		let wake_ref = reader_ref.clone();
		queue_position.adopt(start, move || {
			if let Some(reader_ref) = wake_ref.get() {
				let _ = reader_ref.send(EphemeralSubscriptionReaderMessage::Wake);
			}
		});
		let reader = EphemeralSubscriptionReader::new(
			engine,
			queue,
			queue_position.clone(),
			commit_log_consumer,
			consumer_position,
			start,
			start_lsn,
			loader_handle.actor_ref().clone(),
		);
		let handle = spawner.spawn_subscription("sub-subscription-ephemeral-reader", reader);
		let _ = reader_ref.set(handle.actor_ref().clone());

		Ok(Self {
			reader: Mutex::new(Some(handle)),
			state,
			running: AtomicBool::new(true),
			_worker_handles: Mutex::new(worker_handles),
			_loader_handle: loader_handle,
		})
	}

	pub fn service_handle(&self) -> EphemeralSubscriptionServiceRef {
		Arc::new(EphemeralSubscriptionServiceImpl {
			state: self.state.clone(),
		})
	}

	pub fn store(&self) -> &Arc<EphemeralSubscriptionStore> {
		&self.state.store
	}

	#[inline]
	fn resolve_worker_count(catalog: &Catalog, spawner: &ActorSpawner) -> usize {
		let configured = catalog.get_config_uint16(ConfigKey::EphemeralSubscriptionWorkerThreads) as usize;
		// A single worker keeps dispatch order deterministic when there is only one thread to
		// dispatch on, which is what the dst/wasm builds need.
		if cfg!(reifydb_single_threaded) && configured == 0 {
			return 1;
		}
		if configured == 0 {
			spawner.pools().subscription_thread_count()
		} else {
			configured
		}
		.max(2)
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	fn spawn_worker_pool(
		engine: &StandardEngine,
		catalog: &Catalog,
		store: &Arc<EphemeralSubscriptionStore>,
		delivery: &Arc<DeliveryBuffer>,
		spawner: &ActorSpawner,
		num_workers: usize,
	) -> (Vec<ActorRef<EphemeralSubscriptionWorkerMessage>>, Vec<ActorHandle<EphemeralSubscriptionWorkerMessage>>)
	{
		let clock = engine.clock().clone();
		let mut workers: Vec<ActorRef<EphemeralSubscriptionWorkerMessage>> = Vec::with_capacity(num_workers);
		let mut worker_handles: Vec<ActorHandle<EphemeralSubscriptionWorkerMessage>> =
			Vec::with_capacity(num_workers);
		for i in 0..num_workers {
			let cat = catalog.clone();
			let routines = engine.executor().routines.clone();
			let rc = RuntimeContext::builder(engine.runtime_context().spawner.clone())
				.clock(clock.clone())
				.rng(engine.runtime_context().rng.fork(b"sub-subscription-ephemeral/worker-pool"))
				.build();
			let provider = Arc::new(EmptyOperatorProvider);
			let substrate = FlowSubstrate::new(engine.dictionary_allocators(), engine.write_tracker());
			let factory = move || {
				FlowEngineInner::new(
					cat,
					routines,
					rc,
					provider,
					substrate,
					OperatorMetricsRegistry::new(),
				)
			};

			let worker = EphemeralSubscriptionWorkerActor::new(
				factory,
				engine.clone(),
				catalog.clone(),
				store.clone(),
				delivery.clone(),
			);
			let handle = spawner.spawn_subscription(&worker_name(i), worker);
			workers.push(handle.actor_ref().clone());
			worker_handles.push(handle);
		}
		(workers, worker_handles)
	}
}

impl Shutdown for EphemeralSubscriptionSubsystem {
	fn shutdown(&self) -> Result<(), ValueError> {
		if self.running.compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire).is_err() {
			return Ok(());
		}
		let errors = ShutdownErrors::new("ephemeral_subscription");
		if let Some(handle) = self.reader.lock().take() {
			let _ = handle.actor_ref().send(EphemeralSubscriptionReaderMessage::Shutdown);
			let _ = handle.join();
		}
		errors.finish()
	}
}

impl Subsystem for EphemeralSubscriptionSubsystem {
	fn name(&self) -> &'static str {
		"ephemeral_subscription"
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

impl HasVersion for EphemeralSubscriptionSubsystem {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Ephemeral subscription subsystem".to_string(),
			r#type: ComponentType::Subsystem,
		}
	}
}

pub struct EphemeralSubscriptionSubsystemFactory;

impl SubsystemFactory for EphemeralSubscriptionSubsystemFactory {
	fn provide_interceptors(&self, builder: InterceptorBuilder, _ioc: &IocContainer) -> InterceptorBuilder {
		builder
	}

	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let engine = ioc.resolve::<StandardEngine>()?;
		let queue = ioc.resolve::<CommitQueue>()?;
		let queue_position = ioc.resolve::<EphemeralSubscriptionQueuePosition>()?;
		let clock = ioc.resolve::<Clock>()?;

		let runtime_context = RuntimeContext::builder(engine.runtime_context().spawner.clone())
			.clock(clock)
			.rng(engine.runtime_context().rng.fork(b"sub-subscription-ephemeral/create"))
			.build();
		let store = Arc::new(EphemeralSubscriptionStore::new(StoreCapacity::new(1024)));

		let consumer_position = ReaderPosition::new();
		ioc.register_service::<ReaderPosition>(consumer_position.clone());

		let source_tracker = EphemeralSubscriptionSourceTracker::new();
		let position_tracker = EphemeralSubscriptionPositionTracker::new();

		ioc.register_service::<EphemeralSubscriptionPositionSampler>(
			EphemeralSubscriptionPositionSampler::new({
				let source_tracker = source_tracker.clone();
				let position_tracker = position_tracker.clone();
				let store = store.clone();
				move || {
					compute_ephemeral_subscription_positions(
						&source_tracker,
						&position_tracker,
						&store,
					)
				}
			}),
		);

		let loader_metrics = CommitLoaderMetrics::new("ephemeral_subscription_loader");
		ioc.resolve::<MetricsRegistry>()?.register_collector(Arc::new(loader_metrics.clone()));

		let subsystem = EphemeralSubscriptionSubsystem::new(
			engine,
			queue,
			queue_position,
			store.clone(),
			runtime_context,
			consumer_position,
			source_tracker,
			position_tracker,
			loader_metrics,
		)?;

		let service = subsystem.service_handle();
		ioc.register_service::<EphemeralSubscriptionServiceRef>(service);
		ioc.register_service::<Arc<EphemeralSubscriptionStore>>(store.clone());

		let inspector: EphemeralSubscriptionInspectorRef = Arc::new(EphemeralSubscriptionInspectorImpl {
			store,
		});
		ioc.register_service::<EphemeralSubscriptionInspectorRef>(inspector);

		Ok(Box::new(subsystem))
	}
}

#[cfg(test)]
mod tests;
