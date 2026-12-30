// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	sync::Arc,
};

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		storage::StorageId,
	},
	lifecycle::{
		class::LifecycleClass,
		progress::Progress,
		task::{LifecycleLane, LifecycleTask},
	},
};
use reifydb_store_multi::store::StandardMultiStore;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::{debug, instrument};

use crate::plane::LifecyclePlane;

pub struct DroppedStorageTask {
	engine: StandardEngine,
	store: StandardMultiStore,
	plane: LifecyclePlane,
	config: Arc<dyn GetConfig>,
	first_seen: BTreeMap<StorageId, CommitVersion>,
}

impl DroppedStorageTask {
	pub fn new(
		engine: StandardEngine,
		store: StandardMultiStore,
		plane: LifecyclePlane,
		config: Arc<dyn GetConfig>,
	) -> Self {
		Self {
			engine,
			store,
			plane,
			config,
			first_seen: BTreeMap::new(),
		}
	}

	fn sweep(&mut self) -> Result<Progress, ValueError> {
		let floor =
			self.plane.cutoff_with_binding(LifecycleClass::DroppedStorage, self.engine.clock().now(), None);
		let cutoff = floor.as_ref().and_then(|(floor, _)| floor.version());
		let unknown = self.unknown_storages()?;
		let next_version = CommitVersion(self.engine.current_version()?.0 + 1);
		self.first_seen.retain(|storage, _| unknown.contains(storage));
		for storage in unknown {
			self.first_seen.entry(storage).or_insert(next_version);
		}

		let removable: Vec<StorageId> = self
			.first_seen
			.iter()
			.filter(|(_, seen)| cutoff.is_some_and(|cutoff| cutoff >= **seen))
			.map(|(storage, _)| *storage)
			.collect();
		let batch = (self.config.get_config_uint64(ConfigKey::HistoricalGcBatchSize) as usize).max(1);
		let mut removed = 0;
		let mut backlog = 0;
		for storage in removable {
			match self.store.remove_storage(storage, batch)? {
				Progress::Yielded => backlog += 1,
				Progress::Exhausted => {
					self.first_seen.remove(&storage);
					removed += 1;
				}
			}
		}
		self.plane.record_reclamation(LifecycleClass::DroppedStorage, floor, removed, backlog);
		if removed > 0 {
			debug!(removed, backlog, "dropped storages removed");
		}
		Ok(if backlog > 0 {
			Progress::Yielded
		} else {
			Progress::Exhausted
		})
	}

	fn unknown_storages(&self) -> Result<BTreeSet<StorageId>, ValueError> {
		let stored = self.store.list_storages()?;
		let catalog = self.engine.catalog();
		let mut query = self.engine.begin_query(IdentityId::system())?;
		let mut txn = Transaction::Query(&mut query);
		let mut unknown = BTreeSet::new();
		for storage in stored.into_iter().filter(|storage| !storage.is_system()) {
			let known = match storage {
				StorageId::Table(id) => catalog.find_table(&mut txn, id)?.is_some(),
				StorageId::View(id) => catalog.find_view(&mut txn, id)?.is_some(),
				StorageId::RingBuffer(id) => catalog.find_ringbuffer(&mut txn, id)?.is_some(),
				StorageId::Series(id) => catalog.find_series(&mut txn, id)?.is_some(),
				StorageId::Queue(id) => catalog.find_queue(&mut txn, id)?.is_some(),
			};
			if !known {
				unknown.insert(storage);
			}
		}
		Ok(unknown)
	}
}

impl LifecycleTask for DroppedStorageTask {
	fn name(&self) -> &'static str {
		"dropped-storage"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Storage
	}

	fn interval(&self) -> Duration {
		self.config.get_config_duration(ConfigKey::HistoricalGcInterval)
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[LifecycleClass::DroppedStorage]
	}

	#[instrument(name = "lifecycle::gc::dropped::slice", level = "debug", skip_all)]
	fn run_slice(&mut self) -> Progress {
		match self.sweep() {
			Ok(progress) => progress,
			Err(e) => panic!("the cleanup of dropped storages failed: {}", e),
		}
	}
}
