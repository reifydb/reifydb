// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::{buffer::QueueId, object::NamespaceId},
		queue::Queue,
	},
};

use crate::cache::{CatalogCache, MultiVersionQueue};

impl CatalogCache {
	pub fn find_queue_at(&self, queue: QueueId, version: CommitVersion) -> Option<Queue> {
		self.queues.get(&queue).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_queue_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Queue> {
		self.queues_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let queue_id = *entry.value();
			self.find_queue_at(queue_id, version)
		})
	}

	pub fn find_queue(&self, queue: QueueId) -> Option<Queue> {
		self.queues.get(&queue).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_queue_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Queue> {
		self.queues_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let queue_id = *entry.value();
			self.find_queue(queue_id)
		})
	}

	pub fn set_queue(&self, id: QueueId, version: CommitVersion, queue: Option<Queue>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.queues.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.queues_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.queues.get_or_insert_with(id, MultiVersionQueue::new);
		if let Some(new) = queue {
			self.queues_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
