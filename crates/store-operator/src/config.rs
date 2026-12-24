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
			dirty_bytes: if default::TESTING {
				default::store::OPERATOR_BUFFER_BYTES_TESTING
			} else {
				default::store::OPERATOR_BUFFER_BYTES
			},
			dirty_entries: if default::TESTING {
				default::store::OPERATOR_BUFFER_ENTRIES_TESTING
			} else {
				default::store::OPERATOR_BUFFER_ENTRIES
			},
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
			flush_interval: if default::TESTING {
				default::store::OPERATOR_BUFFER_FLUSH_EVERY_TESTING
			} else {
				default::store::OPERATOR_BUFFER_FLUSH_EVERY
			},
			point_cache: if default::TESTING {
				default::store::OPERATOR_POINT_CACHE_BYTES_TESTING
			} else {
				default::store::OPERATOR_POINT_CACHE_BYTES
			},
			point_cache_admit_reads: if default::TESTING {
				default::store::OPERATOR_POINT_CACHE_ADMIT_READS_TESTING
			} else {
				default::store::OPERATOR_POINT_CACHE_ADMIT_READS
			},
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
