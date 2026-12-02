// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{Flow, FlowEntry, FlowId},
		id::object::NamespaceId,
		view::ViewKind,
	},
};

use crate::cache::{CatalogCache, MultiVersionFlow};

impl CatalogCache {
	pub fn find_flow_entry_at(&self, flow: FlowId, version: CommitVersion) -> Option<FlowEntry> {
		self.flows.get(&flow).and_then(|entry| entry.value().get(version))
	}

	pub fn find_flow_at(&self, flow: FlowId, version: CommitVersion) -> Option<Flow> {
		self.find_flow_entry_at(flow, version).map(|entry| entry.flow)
	}

	pub fn find_flow_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<Flow> {
		self.flows_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let flow_id = *entry.value();
			self.find_flow_at(flow_id, version)
		})
	}

	pub fn find_flow(&self, flow: FlowId) -> Option<Flow> {
		self.flows.get(&flow).and_then(|entry| entry.value().get_latest()).map(|entry| entry.flow)
	}

	pub fn find_flow_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Flow> {
		self.flows_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let flow_id = *entry.value();
			self.find_flow(flow_id)
		})
	}

	pub fn list_flow_entries_at(&self, version: CommitVersion) -> Vec<FlowEntry> {
		self.flows.iter().filter_map(|entry| entry.value().get(version)).collect()
	}

	pub fn list_all_flows_at(&self, version: CommitVersion) -> Vec<Flow> {
		self.list_flow_entries_at(version).into_iter().map(|entry| entry.flow).collect()
	}

	pub fn transactional_flows_at(&self, version: CommitVersion) -> Arc<[FlowDag]> {
		self.transactional_flows.get(version).unwrap_or_else(|| Arc::from(Vec::new()))
	}

	pub fn refresh_transactional_flows(&self, version: CommitVersion) {
		let flows: Vec<FlowDag> = self
			.flows
			.iter()
			.filter_map(|entry| entry.value().get(version))
			.filter(|entry| {
				entry.dag.sink_views().any(|view| {
					self.find_view_at(view, version)
						.is_some_and(|def| def.kind() == ViewKind::Transactional)
				})
			})
			.map(|entry| entry.dag)
			.collect();
		self.transactional_flows.insert(version, Arc::from(flows));
	}

	pub fn set_flow(&self, id: FlowId, version: CommitVersion, entry: Option<FlowEntry>) {
		let _guard = self.write_lock.lock();
		if let Some(existing) = self.flows.get(&id)
			&& let Some(pre) = existing.value().get_latest()
		{
			self.flows_by_name.remove(&(pre.flow.namespace, pre.flow.name.clone()));
		}

		let multi = self.flows.get_or_insert_with(id, MultiVersionFlow::new);
		if let Some(new) = entry {
			self.flows_by_name.insert((new.flow.namespace, new.flow.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
