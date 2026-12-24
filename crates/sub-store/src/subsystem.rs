// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};
use reifydb_runtime::shutdown::Shutdown;
#[cfg(feature = "column")]
use reifydb_runtime::{actor::system::ActorHandle, shutdown::ShutdownErrors, sync::mutex::Mutex};
#[cfg(feature = "column")]
use reifydb_store_column::{compress::CompressionProfile, store::ColumnStore};
use reifydb_sub_api::subsystem::{HealthStatus, Subsystem};
use reifydb_value::{error::ValueError, value::duration::Duration};
use tracing::debug;
#[cfg(feature = "column")]
use tracing::info;

#[cfg(feature = "column")]
use crate::column::actor::SeriesMessage;

#[derive(Clone, Debug)]
pub struct StorageConfig {
	pub series_tick_interval: Duration,

	pub series_bucket_width: u64,

	pub series_seal_delay: Duration,

	pub series_merge_buckets: u64,

	pub series_merge_file_delay: Duration,

	pub materialize: bool,

	#[cfg(feature = "column")]
	pub compression: CompressionProfile,
}

impl Default for StorageConfig {
	fn default() -> Self {
		Self {
			series_tick_interval: Duration::from_seconds(1).unwrap(),

			series_bucket_width: 3_600 * 1_000_000_000,
			series_seal_delay: Duration::from_seconds(5).unwrap(),
			series_merge_buckets: 1,
			series_merge_file_delay: Duration::from_seconds(60).unwrap(),

			materialize: false,

			#[cfg(feature = "column")]
			compression: CompressionProfile::Default,
		}
	}
}

pub struct StorageSubsystem {
	#[cfg(feature = "column")]
	block_store: ColumnStore,
	#[cfg(feature = "column")]
	series: Mutex<Option<ActorHandle<SeriesMessage>>>,
	running: Arc<AtomicBool>,
}

impl StorageSubsystem {
	#[cfg(feature = "column")]
	pub fn new(block_store: ColumnStore, series: Option<ActorHandle<SeriesMessage>>) -> Self {
		info!("Storage (columnar materialization) subsystem started");
		Self {
			block_store,
			series: Mutex::new(series),
			running: Arc::new(AtomicBool::new(true)),
		}
	}

	#[cfg(not(feature = "column"))]
	pub fn new() -> Self {
		Self {
			running: Arc::new(AtomicBool::new(false)),
		}
	}

	#[cfg(feature = "column")]
	pub fn block_store(&self) -> ColumnStore {
		self.block_store.clone()
	}
}

#[cfg(not(feature = "column"))]
impl Default for StorageSubsystem {
	fn default() -> Self {
		Self::new()
	}
}

impl HasVersion for StorageSubsystem {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: "sub-store".to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "General storage subsystem".to_string(),
			r#type: ComponentType::Subsystem,
		}
	}
}

impl Shutdown for StorageSubsystem {
	fn shutdown(&self) -> Result<(), ValueError> {
		if !self.running.swap(false, Ordering::SeqCst) {
			return Ok(());
		}

		#[cfg(feature = "column")]
		if let Some(series) = self.series.lock().take() {
			let _ = series.actor_ref().send_blocking(SeriesMessage::Shutdown);
			let mut errors = ShutdownErrors::new("storage");
			if let Err(err) = series.join() {
				errors.fail("series", err);
			}
			errors.finish()?;
		}
		debug!("Storage subsystem stopped");
		Ok(())
	}
}

impl Subsystem for StorageSubsystem {
	fn name(&self) -> &'static str {
		"storage"
	}

	fn is_running(&self) -> bool {
		self.running.load(Ordering::SeqCst)
	}

	fn health_status(&self) -> HealthStatus {
		if self.running.load(Ordering::SeqCst) {
			HealthStatus::Healthy
		} else {
			HealthStatus::Failed {
				description: "Storage subsystem not running".to_string(),
			}
		}
	}

	fn as_any(&self) -> &dyn Any {
		self
	}
}
