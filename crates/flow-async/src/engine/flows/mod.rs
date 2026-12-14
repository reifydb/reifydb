// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{FlowId, OperatorId},
		object::ObjectId,
	},
};
use reifydb_value::reifydb_assertions;

use crate::engine::FlowEngineInner;

impl FlowEngineInner {
	pub fn register_flow_dag(&mut self, flow: FlowDag) {
		reifydb_assertions! {
			assert!(
				self.flows.values().all(|registered| registered.ephemeral == flow.ephemeral),
				"an engine holding both durable and ephemeral flows keys two different operators \
				 under the same flow and operator id, and dropping one takes the other's state"
			);
		}
		self.analyzer.add(flow.clone());
		self.flows.insert(flow.id, flow);
	}

	pub fn add_source(&mut self, flow: FlowId, operator: OperatorId, object: ObjectId) {
		let operators = self.sources.entry(object).or_default();

		let entry = (flow, operator);
		if !operators.contains(&entry) {
			operators.push(entry);
		}
	}

	pub fn add_lookup_source(&mut self, flow: FlowId, operator: OperatorId, object: ObjectId) {
		let operators = self.lookup_sources.entry(object).or_default();

		let entry = (flow, operator);
		if !operators.contains(&entry) {
			operators.push(entry);
		}
	}

	pub fn flow_watermark_sources(&self, flow: &FlowDag) -> Vec<OperatorId> {
		let lookups: Vec<OperatorId> = self
			.lookup_sources
			.values()
			.flatten()
			.filter(|(registered, _)| *registered == flow.id)
			.map(|(_, operator)| *operator)
			.collect();
		let sources: Vec<OperatorId> = flow
			.topological_order()
			.iter()
			.copied()
			.filter(|id| {
				lookups.contains(id)
					|| flow.get_operator(id).is_some_and(|operator| operator.ty.declares_time())
			})
			.collect();
		let timed: Vec<OperatorId> =
			sources.iter().copied().filter(|id| !self.untimed_sources.contains(&(flow.id, *id))).collect();
		if timed.is_empty() {
			sources
		} else {
			timed
		}
	}

	pub fn add_sink(&mut self, flow: FlowId, operator: OperatorId, sink: ObjectId) {
		let operators = self.sinks.entry(sink).or_default();

		let entry = (flow, operator);
		if !operators.contains(&entry) {
			operators.push(entry);
		}

		let registered = self.sinks_by_flow.entry(flow).or_default();
		let entry = (sink, operator);
		if !registered.contains(&entry) {
			registered.push(entry);
		}
	}

	pub fn clear(&mut self) {
		self.timers.clear();
		self.operators.clear();
		self.durable_sinks.clear();
		self.flows.clear();
		self.sources.clear();
		self.lookup_sources.clear();
		self.sinks.clear();
		self.sinks_by_flow.clear();
		self.untimed_sources.clear();
		self.analyzer.clear();
	}

	pub fn remove_flow(&mut self, flow_id: FlowId) {
		let flow = self.flows.get(&flow_id);
		let node_ids: Vec<OperatorId> = flow.map(|flow| flow.get_operator_ids().collect()).unwrap_or_default();
		let member_states: Vec<OperatorId> = flow
			.map(|flow| {
				flow.get_operator_ids()
					.filter_map(|id| flow.get_operator(&id))
					.flat_map(|node| node.ty.members().iter().map(|member| member.state))
					.collect()
			})
			.unwrap_or_default();
		let ephemeral = flow.is_some_and(|flow| flow.ephemeral);

		self.timers.remove_flow(flow_id);

		for operator_id in node_ids {
			self.operators.remove(&(flow_id, operator_id));
			self.durable_sinks.remove(&(flow_id, operator_id));
			if ephemeral {
				continue;
			}
			if let Some(store) = self.substrate.operators.as_ref() {
				store.drop_operator(operator_id).expect("recording an operator state drop cannot fail");
			}
		}
		if !ephemeral && let Some(store) = self.substrate.operators.as_ref() {
			for state in member_states {
				store.drop_operator(state).expect("recording a member state drop cannot fail");
			}
		}

		for entries in self.sources.values_mut() {
			entries.retain(|(fid, _)| *fid != flow_id);
		}
		self.sources.retain(|_, v| !v.is_empty());

		for entries in self.lookup_sources.values_mut() {
			entries.retain(|(fid, _)| *fid != flow_id);
		}
		self.lookup_sources.retain(|_, v| !v.is_empty());

		for entries in self.sinks.values_mut() {
			entries.retain(|(fid, _)| *fid != flow_id);
		}
		self.sinks.retain(|_, v| !v.is_empty());
		self.sinks_by_flow.remove(&flow_id);
		self.untimed_sources.retain(|(fid, _)| *fid != flow_id);

		self.flows.remove(&flow_id);

		self.analyzer.remove(flow_id);
	}
}

#[cfg(test)]
mod tests;
