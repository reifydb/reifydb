// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::{buffer::RingBufferId, object::NamespaceId},
		ringbuffer::RingBuffer,
	},
};

use crate::cache::{CatalogCache, MultiVersionRingBuffer};

impl CatalogCache {
	pub fn find_ringbuffer_at(&self, ringbuffer: RingBufferId, version: CommitVersion) -> Option<RingBuffer> {
		self.ringbuffers.get(&ringbuffer).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_ringbuffer_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<RingBuffer> {
		self.ringbuffers_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let ringbuffer_id = *entry.value();
			self.find_ringbuffer_at(ringbuffer_id, version)
		})
	}

	pub fn find_ringbuffer(&self, ringbuffer: RingBufferId) -> Option<RingBuffer> {
		self.ringbuffers.get(&ringbuffer).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_ringbuffer_by_name(&self, namespace: NamespaceId, name: &str) -> Option<RingBuffer> {
		self.ringbuffers_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let ringbuffer_id = *entry.value();
			self.find_ringbuffer(ringbuffer_id)
		})
	}

	pub fn set_ringbuffer(&self, id: RingBufferId, version: CommitVersion, ringbuffer: Option<RingBuffer>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.ringbuffers.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.ringbuffers_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.ringbuffers.get_or_insert_with(id, MultiVersionRingBuffer::new);
		if let Some(new) = ringbuffer {
			self.ringbuffers_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
