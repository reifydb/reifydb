// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_target = "host")]
use std::path::PathBuf;
#[cfg(feature = "column")]
use std::sync::Arc;

use reifydb_core::util::ioc::IocContainer;
#[cfg(feature = "column")]
use reifydb_engine_api::engine::StandardEngine;
#[cfg(feature = "column")]
use reifydb_model::interface::store_trigger::StoreTrigger;
#[cfg(feature = "column")]
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSpawner},
	sync::waiter::WaiterHandle,
};
#[cfg(feature = "column")]
use reifydb_store_column::{compress::Compressor, store::ColumnStore};
#[cfg(feature = "column")]
use reifydb_store_column_api::block_encoding::registry::BlockEncodings;
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_value::error::ValueError;
#[cfg(feature = "column")]
use reifydb_value::value::duration::Duration;

#[cfg(feature = "column")]
use crate::column::actor::{SeriesMessage, series::SeriesMaterializationActor};
use crate::subsystem::{StorageConfig, StorageSubsystem};

#[cfg(all(feature = "column", not(reifydb_dst)))]
const RUN_TIMEOUT: Duration = Duration::from_seconds_const(30);
#[cfg(feature = "column")]
const START_TIMEOUT: Duration = Duration::from_seconds_const(30);

#[cfg(feature = "column")]
fn run(spawner: &ActorSpawner, series: &ActorRef<SeriesMessage>) {
	let waiter = Arc::new(WaiterHandle::new());
	let sent = series
		.send_blocking(SeriesMessage::Run {
			waiter: waiter.clone(),
		})
		.is_ok();
	if sent {
		await_answer(spawner, &waiter);
	}
}

#[cfg(all(feature = "column", not(reifydb_dst)))]
fn await_answer(_spawner: &ActorSpawner, waiter: &WaiterHandle) {
	assert!(
		waiter.wait_timeout(RUN_TIMEOUT),
		"the series materialization actor did not answer within {RUN_TIMEOUT:?}"
	);
}

#[cfg(all(feature = "column", reifydb_dst))]
fn await_answer(spawner: &ActorSpawner, waiter: &WaiterHandle) {
	spawner.system().run_until_idle_or_panic();
	assert!(
		waiter.wait_timeout(Duration::from_seconds_const(0)),
		"the series materialization actor did not answer once every actor was idle"
	);
}

pub struct StorageSubsystemFactory {
	#[cfg_attr(not(feature = "column"), allow(dead_code))]
	config: StorageConfig,
	#[cfg(reifydb_target = "host")]
	column_dir: Option<PathBuf>,
	#[cfg(feature = "column")]
	column_store: Option<ColumnStore>,
}

impl StorageSubsystemFactory {
	pub fn new(config: StorageConfig) -> Self {
		Self {
			config,
			#[cfg(reifydb_target = "host")]
			column_dir: None,
			#[cfg(feature = "column")]
			column_store: None,
		}
	}

	#[cfg(reifydb_target = "host")]
	pub fn with_column_dir(mut self, dir: Option<PathBuf>) -> Self {
		self.column_dir = dir;
		self
	}

	#[cfg(feature = "column")]
	pub fn with_column_store(mut self, store: ColumnStore) -> Self {
		self.column_store = Some(store);
		self
	}
}

impl Default for StorageSubsystemFactory {
	fn default() -> Self {
		Self::new(StorageConfig::default())
	}
}

impl SubsystemFactory for StorageSubsystemFactory {
	#[cfg(feature = "column")]
	fn create(self: Box<Self>, ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		let spawner = ioc.resolve::<ActorSpawner>()?;
		let engine = ioc.resolve::<StandardEngine>()?;
		let block_encodings = ioc.resolve::<BlockEncodings>()?;

		let block_store = match self.column_store.clone() {
			Some(store) => store,
			#[cfg(reifydb_target = "host")]
			None => match self.column_dir.clone() {
				Some(dir) => ColumnStore::host(dir)?,
				None => ColumnStore::memory()?,
			},
			#[cfg(not(reifydb_target = "host"))]
			None => ColumnStore::memory()?,
		};

		ioc.register_service::<Arc<ColumnStore>>(Arc::new(block_store.clone()));

		if !self.config.materialize {
			return Ok(Box::new(StorageSubsystem::new(block_store, None)));
		}

		let compressor = || Compressor::with_profile(block_store.session().clone(), self.config.compression);

		let series_actor = SeriesMaterializationActor::new(
			engine,
			block_store.clone(),
			compressor(),
			block_encodings,
			self.config.series_tick_interval,
			self.config.series_bucket_width,
			self.config.series_seal_delay,
			self.config.series_merge_buckets,
			self.config.series_merge_file_delay,
		);
		let ready = series_actor.ready();
		let series = spawner.spawn_storage("storage-materialize-series", series_actor);
		assert!(
			ready.wait_timeout(START_TIMEOUT),
			"the series materialization actor did not start within {START_TIMEOUT:?}"
		);
		let series_ref = series.actor_ref().clone();
		ioc.register_service::<StoreTrigger>(StoreTrigger::new(move || run(&spawner, &series_ref)));

		Ok(Box::new(StorageSubsystem::new(block_store, Some(series))))
	}

	#[cfg(not(feature = "column"))]
	fn create(self: Box<Self>, _ioc: &IocContainer) -> Result<Box<dyn Subsystem>, ValueError> {
		Ok(Box::new(StorageSubsystem::new()))
	}
}
