// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::store::WalFloorCheckpoint;
use reifydb_model::default;
use reifydb_runtime::actor::system::ActorSpawner;
use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

use crate::{flush::FlushProbe, persistent::PersistentTier};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferLimits {
	pub dirty_bytes: ByteSize,
	pub dirty_entries: u64,
}

impl Default for BufferLimits {
	fn default() -> Self {
		Self {
			dirty_bytes: default::store::operator_buffer_bytes(),
			dirty_entries: default::store::operator_buffer_entries(),
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferedDiskConfig {
	pub buffer: BufferLimits,
	pub flush_interval: Duration,
	pub point_cache: ByteSize,
	pub point_cache_admit_reads: u8,
}

impl Default for BufferedDiskConfig {
	fn default() -> Self {
		Self {
			buffer: BufferLimits::default(),
			flush_interval: default::store::operator_buffer_flush_every(),
			point_cache: default::store::operator_point_cache_bytes(),
			point_cache_admit_reads: default::store::operator_point_cache_admit_reads(),
		}
	}
}

#[derive(Debug, Clone, Copy, Default)]
pub struct MemoryOnlyConfig {}

#[derive(Clone)]
pub struct BufferedDiskWiring {
	pub persistent: OperatorPersistentConfig,
	pub spawner: ActorSpawner,
	pub hooks: FlushProbe,
}

#[derive(Clone)]
pub struct OperatorPersistentConfig {
	pub storage: PersistentTier,
	pub checkpoint: Option<Arc<dyn WalFloorCheckpoint>>,
}

impl OperatorPersistentConfig {
	pub fn opened(storage: PersistentTier) -> Self {
		Self {
			storage,
			checkpoint: None,
		}
	}

	pub fn opened_with_checkpoint(storage: PersistentTier, checkpoint: Arc<dyn WalFloorCheckpoint>) -> Self {
		Self {
			storage,
			checkpoint: Some(checkpoint),
		}
	}
}
