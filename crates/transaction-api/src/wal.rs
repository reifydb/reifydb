// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::Any, ops::Deref, sync::Arc};

use reifydb_core::{
	interface::commit::{CommitLog, FlowWal},
	wal::{lsn::Lsn, sync::WalMode},
};
use reifydb_model::default::wal::segment_bytes;
use reifydb_runtime::actor::system::ActorSpawner;
use reifydb_value::byte_size::ByteSize;

pub trait CommitWalApi: Any + Send + Sync {
	fn mode(&self) -> WalMode;

	fn appended(&self) -> Option<Lsn>;

	fn durable(&self) -> Option<Lsn>;

	fn record_limit(&self) -> ByteSize;

	fn flow_wal(&self, spawner: &ActorSpawner) -> FlowWal;

	fn commit_log(&self, reader: &str) -> Arc<dyn CommitLog>;
}

#[derive(Clone)]
pub struct CommitWal(Arc<dyn CommitWalApi>);

impl CommitWal {
	pub fn new(api: Arc<dyn CommitWalApi>) -> Self {
		Self(api)
	}
}

impl Deref for CommitWal {
	type Target = dyn CommitWalApi;

	fn deref(&self) -> &Self::Target {
		&*self.0
	}
}

pub fn commit_record_limit(wal: &CommitWal) -> ByteSize {
	wal.record_limit()
}

pub fn flow_wal(wal: &CommitWal, spawner: &ActorSpawner) -> FlowWal {
	wal.flow_wal(spawner)
}

#[derive(Clone, Copy)]
pub struct WalConfig {
	pub mode: WalMode,
	pub segment_bytes: ByteSize,
}

pub struct WalConfigurator {
	mode: WalMode,
	segment_bytes: ByteSize,
}

impl Default for WalConfigurator {
	fn default() -> Self {
		Self {
			mode: WalMode::default(),
			segment_bytes: segment_bytes(),
		}
	}
}

impl WalConfigurator {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn mode(mut self, mode: WalMode) -> Self {
		self.mode = mode;
		self
	}

	pub fn segment_bytes(mut self, segment_bytes: ByteSize) -> Self {
		self.segment_bytes = segment_bytes;
		self
	}

	pub fn configure(self) -> WalConfig {
		WalConfig {
			mode: self.mode,
			segment_bytes: self.segment_bytes,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointedStore {
	Multi,
	Single,
	Operator,
}

impl CheckpointedStore {
	pub fn log_floor_name(self) -> &'static str {
		match self {
			CheckpointedStore::Multi => "multi",
			CheckpointedStore::Single => "single",
			CheckpointedStore::Operator => "operator",
		}
	}
}
