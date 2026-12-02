// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::{connector::SinkId, object::NamespaceId},
		sink::Sink,
	},
};

use crate::cache::{CatalogCache, MultiVersionSink};

impl CatalogCache {
	pub fn find_sink_at(&self, sink: SinkId, version: CommitVersion) -> Option<Sink> {
		self.sinks.get(&sink).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_sink_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<Sink> {
		self.sinks_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let sink_id = *entry.value();
			self.find_sink_at(sink_id, version)
		})
	}

	pub fn find_sink(&self, sink: SinkId) -> Option<Sink> {
		self.sinks.get(&sink).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_sink_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Sink> {
		self.sinks_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let sink_id = *entry.value();
			self.find_sink(sink_id)
		})
	}

	pub fn set_sink(&self, id: SinkId, version: CommitVersion, sink: Option<Sink>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.sinks.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.sinks_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.sinks.get_or_insert_with(id, MultiVersionSink::new);
		if let Some(new) = sink {
			self.sinks_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
