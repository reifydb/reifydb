// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread,
};

use dashmap::DashMap;
use mpsc::Sender;
use reifydb_core::util::ioc::IocContainer;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};
use reifydb_runtime::{
	context::clock::Clock,
	fatal::describe_payload,
	shutdown::{Shutdown, ShutdownErrors},
	sync::mutex::Mutex,
};
use reifydb_sub_api::subsystem::{HealthStatus, Subsystem};
use reifydb_value::{error::ValueError, reifydb_assertions};
use tokio::{runtime::Handle, sync::mpsc, task::JoinHandle};
use tracing::{debug, info, instrument};

use crate::{
	coordinator,
	coordinator::TaskCoordinatorMessage,
	handle::TaskHandle,
	registry::{TaskEntry, TaskRegistry},
	task::ScheduledTask,
};

pub struct TaskSubsystem {
	running: AtomicBool,

	handle: Mutex<Option<TaskHandle>>,

	coordinator_tx: Mutex<Option<Sender<TaskCoordinatorMessage>>>,

	coordinator_handle: Mutex<Option<JoinHandle<()>>>,

	handle_tokio: Handle,
}

impl TaskSubsystem {
	#[instrument(name = "task::subsystem::new", level = "info", skip(ioc, initial_tasks))]
	pub fn new(ioc: &IocContainer, initial_tasks: Vec<ScheduledTask>) -> Self {
		let clock = ioc.resolve::<Clock>().expect("Clock not registered in IoC");
		let handle_tokio = ioc.resolve::<Handle>().expect("tokio::runtime::Handle not registered in IoC");
		let engine = ioc.resolve::<StandardEngine>().expect("StandardEngine not registered in IoC");
		let registry: TaskRegistry = Arc::new(DashMap::new());

		info!("Starting task subsystem");

		let (coordinator_tx, coordinator_rx) = mpsc::channel(100);

		for task in initial_tasks {
			let next_execution = clock.instant() + task.schedule.initial_delay().to_std();
			registry.insert(
				task.id,
				TaskEntry {
					task: Arc::new(task),
					next_execution,
				},
			);
		}

		let handle = TaskHandle::new(coordinator_tx.clone());

		let coordinator_handle = {
			let registry = registry.clone();
			let clock = clock.clone();
			let engine = engine.clone();
			let coordinator_tokio = handle_tokio.clone();
			handle_tokio.spawn(async move {
				coordinator::run_coordinator(
					registry,
					coordinator_rx,
					clock,
					coordinator_tokio,
					engine,
				)
				.await;
			})
		};

		info!("Task subsystem started");

		Self {
			running: AtomicBool::new(true),
			handle: Mutex::new(Some(handle)),
			coordinator_tx: Mutex::new(Some(coordinator_tx)),
			coordinator_handle: Mutex::new(Some(coordinator_handle)),
			handle_tokio,
		}
	}

	pub fn handle(&self) -> Option<TaskHandle> {
		self.handle.lock().clone()
	}

	#[inline]
	fn claim_shutdown(&self) -> bool {
		self.running.compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire).is_ok()
	}

	#[inline]
	fn drain_coordinator_handles(&self) -> DrainedCoordinator {
		let coordinator_tx = self.coordinator_tx.lock().take();
		let coordinator_handle = self.coordinator_handle.lock().take();

		reifydb_assertions! {
			let tx_present = coordinator_tx.is_some();
			let handle_present = coordinator_handle.is_some();
			assert!(
				tx_present && handle_present,
				"coordinator tx ({tx_present}) and join handle ({handle_present}) must both be \
				 present on the winning shutdown path; claim_shutdown's CAS makes this the sole \
				 drainer, so a None here means the coordinator was torn down out of band and the \
				 worker would skip its Shutdown send or join"
			);
		}

		(coordinator_tx, coordinator_handle)
	}

	#[inline]
	fn join_coordinator_worker(&self, drained: DrainedCoordinator, errors: &mut ShutdownErrors) {
		let (coordinator_tx, coordinator_handle) = drained;
		let handle_tokio = self.handle_tokio.clone();
		let worker = thread::spawn(move || {
			if let Some(coordinator_tx) = coordinator_tx {
				let _ = coordinator_tx.blocking_send(TaskCoordinatorMessage::Shutdown);
			}
			coordinator_handle.map(|join_handle| handle_tokio.block_on(join_handle))
		});
		match worker.join() {
			Ok(Some(Err(err))) if err.is_cancelled() => {
				debug!("Task coordinator was cancelled by its runtime shutting down")
			}
			Ok(Some(Err(err))) => errors.fail("coordinator", err),
			Ok(_) => {}
			Err(payload) => errors
				.fail("shutdown worker", format!("thread panicked: {}", describe_payload(&payload))),
		}
	}

	#[inline]
	fn clear_handle(&self) {
		*self.handle.lock() = None;
	}
}

type DrainedCoordinator = (Option<Sender<TaskCoordinatorMessage>>, Option<JoinHandle<()>>);

impl Shutdown for TaskSubsystem {
	#[instrument(name = "task::subsystem::shutdown", level = "info", skip(self))]
	fn shutdown(&self) -> Result<(), ValueError> {
		if !self.claim_shutdown() {
			return Ok(());
		}

		info!("Shutting down task subsystem");

		let mut errors = ShutdownErrors::new("task");
		let drained = self.drain_coordinator_handles();
		self.join_coordinator_worker(drained, &mut errors);
		self.clear_handle();

		info!("Task subsystem shut down");
		errors.finish()
	}
}

impl Subsystem for TaskSubsystem {
	fn name(&self) -> &'static str {
		"task"
	}

	#[instrument(name = "task::subsystem::is_running", level = "trace", skip(self))]
	fn is_running(&self) -> bool {
		self.running.load(Ordering::Acquire)
	}

	#[instrument(name = "task::subsystem::health_status", level = "trace", skip(self))]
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

impl HasVersion for TaskSubsystem {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Periodic task scheduler subsystem".to_string(),
			r#type: ComponentType::Subsystem,
		}
	}
}
