// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, BTreeSet};

use reifydb_model::{
	common::JoinType,
	flow::{
		dag::FlowDag,
		operator::{LookupObject, OperatorDef},
	},
	interface::catalog::{
		flow::{FlowId, OperatorId},
		id::{
			buffer::{RingBufferId, SeriesId},
			object::{TableId, ViewId},
		},
		object::ObjectId,
	},
	operator_with::{Emit, LookupWith},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ObjectReference {
	Table(TableId),
	View(ViewId),
	RingBuffer(RingBufferId),
	Series(SeriesId),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SinkReference {
	View(ViewId),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowSummary {
	pub id: FlowId,
	pub sources: Vec<ObjectReference>,
	pub sinks: Vec<SinkReference>,
	pub node_count: usize,
	pub edge_count: usize,
	pub execution_order: Vec<OperatorId>,
	pub collapsible_operators: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowDependency {
	pub source_flow: FlowId,
	pub target_flow: FlowId,
	pub via_view: ViewId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowDependencyGraph {
	pub flows: Vec<FlowSummary>,
	pub dependencies: Vec<FlowDependency>,
	pub source_tables: BTreeMap<TableId, Vec<FlowId>>,
	pub source_views: BTreeMap<ViewId, Vec<FlowId>>,
	pub source_ringbuffers: BTreeMap<RingBufferId, Vec<FlowId>>,
	pub source_series: BTreeMap<SeriesId, Vec<FlowId>>,
	pub sink_views: BTreeMap<ViewId, FlowId>,
	pub lookup_views: BTreeMap<ViewId, Vec<FlowId>>,
	pub exact_lookup_views: BTreeMap<ViewId, Vec<FlowId>>,
	pub emit_lookup_views: BTreeMap<ViewId, Vec<FlowId>>,
	pub from_views: BTreeMap<ViewId, Vec<FlowId>>,
}

impl FlowDependencyGraph {
	pub fn upstream_closure(&self) -> BTreeMap<ViewId, BTreeSet<ObjectId>> {
		let flows_by_id: BTreeMap<FlowId, &FlowSummary> = self.flows.iter().map(|f| (f.id, f)).collect();
		let lookups_by_flow = lookups_by_flow(&self.lookup_views);

		let mut result = BTreeMap::new();
		for &view in self.sink_views.keys() {
			let mut upstream = BTreeSet::new();
			let mut visited = BTreeSet::new();
			let mut stack = vec![view];

			while let Some(current) = stack.pop() {
				if !visited.insert(current) {
					continue;
				}
				let Some(flow) = self.sink_views.get(&current).and_then(|id| flows_by_id.get(id))
				else {
					continue;
				};
				for source in &flow.sources {
					upstream.insert(object_reference_to_id(source));
					if let ObjectReference::View(v) = source {
						stack.push(*v);
					}
				}
				for &v in lookups_by_flow.get(&flow.id).into_iter().flatten() {
					upstream.insert(ObjectId::View(v));
					stack.push(v);
				}
			}

			result.insert(view, upstream);
		}
		result
	}
}

fn lookups_by_flow(lookup_views: &BTreeMap<ViewId, Vec<FlowId>>) -> BTreeMap<FlowId, Vec<ViewId>> {
	let mut result: BTreeMap<FlowId, Vec<ViewId>> = BTreeMap::new();
	for (&view, readers) in lookup_views {
		for &reader in readers {
			result.entry(reader).or_default().push(view);
		}
	}
	result
}

fn object_reference_to_id(reference: &ObjectReference) -> ObjectId {
	match reference {
		ObjectReference::Table(id) => ObjectId::Table(*id),
		ObjectReference::View(id) => ObjectId::View(*id),
		ObjectReference::RingBuffer(id) => ObjectId::RingBuffer(*id),
		ObjectReference::Series(id) => ObjectId::Series(*id),
	}
}

pub struct FlowGraphAnalyzer {
	flows: Vec<FlowDag>,
	dependency_graph: FlowDependencyGraph,
}

impl FlowGraphAnalyzer {
	pub fn new() -> Self {
		Self {
			flows: Vec::new(),
			dependency_graph: FlowDependencyGraph {
				flows: Vec::new(),
				dependencies: Vec::new(),
				source_tables: BTreeMap::new(),
				source_views: BTreeMap::new(),
				source_ringbuffers: BTreeMap::new(),
				source_series: BTreeMap::new(),
				sink_views: BTreeMap::new(),
				lookup_views: BTreeMap::new(),
				exact_lookup_views: BTreeMap::new(),
				emit_lookup_views: BTreeMap::new(),
				from_views: BTreeMap::new(),
			},
		}
	}

	pub fn add(&mut self, flow: FlowDag) -> FlowSummary {
		let result = Self::analyze_flow(&flow);
		self.flows.retain(|f| f.id() != flow.id());
		self.flows.push(flow);
		self.dependency_graph = self.calculate();
		result
	}

	pub fn add_all(&mut self, flows: impl IntoIterator<Item = FlowDag>) {
		for flow in flows {
			self.flows.retain(|f| f.id() != flow.id());
			self.flows.push(flow);
		}
		self.dependency_graph = self.calculate();
	}

	pub fn remove(&mut self, flow_id: FlowId) {
		self.flows.retain(|f| f.id() != flow_id);
		self.dependency_graph = self.calculate();
	}

	fn analyze_flow(flow: &FlowDag) -> FlowSummary {
		let sources = Self::get_sources(flow);
		let sinks = Self::get_sinks(flow);
		let execution_order = flow.topological_order().to_vec();
		let collapsible_operators = flow.get_operator_ids().into_iter().all(|node_id| {
			flow.get_operator(&node_id).is_some_and(|node| match &node.ty {
				OperatorDef::SourceTable {
					..
				}
				| OperatorDef::SourceView {
					..
				}
				| OperatorDef::SourceRingBuffer {
					..
				}
				| OperatorDef::Filter {
					..
				}
				| OperatorDef::Map {
					..
				}
				| OperatorDef::Extend {
					..
				}
				| OperatorDef::SinkTableView {
					..
				} => true,
				OperatorDef::Join {
					join_type,
					with,
					..
				} => {
					(with.emit != Emit::Off || !with.exact)
						&& with.drop.is_none() && with.forget.is_none()
						&& !(*join_type == JoinType::Left
							&& with.emit != Emit::Off && with.pick.is_none())
				}
				OperatorDef::Lookup {
					with,
					..
				} => {
					(with.emit != Emit::Off || !with.exact)
						&& with.drop.is_none() && with.forget.is_none()
				}
				_ => false,
			})
		});

		FlowSummary {
			id: flow.id(),
			sources,
			sinks,
			node_count: flow.node_count(),
			edge_count: flow.edge_count(),
			execution_order,
			collapsible_operators,
		}
	}

	fn get_sources(flow: &FlowDag) -> Vec<ObjectReference> {
		let mut sources = Vec::new();

		for node_id in flow.get_operator_ids() {
			if let Some(node) = flow.get_operator(&node_id) {
				match &node.ty {
					OperatorDef::SourceTable {
						table,
						..
					} => {
						sources.push(ObjectReference::Table(*table));
					}
					OperatorDef::SourceView {
						view,
					} => {
						sources.push(ObjectReference::View(*view));
					}
					OperatorDef::SourceRingBuffer {
						ringbuffer,
						..
					} => {
						sources.push(ObjectReference::RingBuffer(*ringbuffer));
					}
					OperatorDef::SourceSeries {
						series,
						..
					} => {
						sources.push(ObjectReference::Series(*series));
					}
					_ => {}
				}
			}
		}

		sources
	}

	fn get_sinks(flow: &FlowDag) -> Vec<SinkReference> {
		let mut sinks = Vec::new();

		for node_id in flow.get_operator_ids() {
			if let Some(node) = flow.get_operator(&node_id) {
				let view = match &node.ty {
					OperatorDef::SinkTableView {
						view,
						..
					}
					| OperatorDef::SinkRingBufferView {
						view,
						..
					}
					| OperatorDef::SinkSeriesView {
						view,
						..
					}
					| OperatorDef::SinkQueueView {
						view,
					} => Some(view),
					_ => None,
				};
				if let Some(view) = view {
					sinks.push(SinkReference::View(*view));
				}
			}
		}

		sinks
	}

	fn get_lookup_views(flow: &FlowDag, wanted: impl Fn(&LookupWith) -> bool) -> BTreeSet<ViewId> {
		let mut views = BTreeSet::new();

		for node_id in flow.get_operator_ids() {
			if let Some(node) = flow.get_operator(&node_id)
				&& let OperatorDef::Lookup {
					right: LookupObject::View(view),
					with,
					..
				} = &node.ty && wanted(with)
			{
				views.insert(*view);
			}
		}

		views
	}

	pub fn get_dependency_graph(&self) -> &FlowDependencyGraph {
		&self.dependency_graph
	}

	fn calculate(&self) -> FlowDependencyGraph {
		let mut flow_summaries = Vec::new();
		let mut source_tables: BTreeMap<TableId, Vec<FlowId>> = BTreeMap::new();
		let mut source_views: BTreeMap<ViewId, Vec<FlowId>> = BTreeMap::new();
		let mut source_ringbuffers: BTreeMap<RingBufferId, Vec<FlowId>> = BTreeMap::new();
		let mut source_series: BTreeMap<SeriesId, Vec<FlowId>> = BTreeMap::new();
		let mut sink_views: BTreeMap<ViewId, FlowId> = BTreeMap::new();
		let mut lookup_views: BTreeMap<ViewId, Vec<FlowId>> = BTreeMap::new();
		let mut exact_lookup_views: BTreeMap<ViewId, Vec<FlowId>> = BTreeMap::new();
		let mut emit_lookup_views: BTreeMap<ViewId, Vec<FlowId>> = BTreeMap::new();
		let mut from_views: BTreeMap<ViewId, Vec<FlowId>> = BTreeMap::new();

		for flow in &self.flows {
			let summary = Self::analyze_flow(flow);

			for view_id in Self::get_lookup_views(flow, |_| true) {
				lookup_views.entry(view_id).or_default().push(flow.id());
			}
			for view_id in Self::get_lookup_views(flow, |with| with.exact) {
				exact_lookup_views.entry(view_id).or_default().push(flow.id());
			}
			for view_id in Self::get_lookup_views(flow, |with| with.emit != Emit::Off) {
				emit_lookup_views.entry(view_id).or_default().push(flow.id());
			}

			let lookup_rights: BTreeSet<OperatorId> = flow
				.get_operator_ids()
				.into_iter()
				.filter_map(|node_id| flow.get_operator(&node_id))
				.filter(|node| matches!(node.ty, OperatorDef::Lookup { .. }))
				.filter_map(|node| node.inputs.get(1).copied())
				.collect();
			let read_from: BTreeSet<ViewId> = flow
				.get_operator_ids()
				.into_iter()
				.filter(|node_id| !lookup_rights.contains(node_id))
				.filter_map(|node_id| match flow.get_operator(&node_id).map(|node| &node.ty) {
					Some(OperatorDef::SourceView {
						view,
					}) => Some(*view),
					_ => None,
				})
				.collect();
			for view_id in read_from {
				from_views.entry(view_id).or_default().push(flow.id());
			}

			for source in &summary.sources {
				match source {
					ObjectReference::Table(table_id) => {
						source_tables.entry(*table_id).or_default().push(flow.id());
					}
					ObjectReference::View(view_id) => {
						source_views.entry(*view_id).or_default().push(flow.id());
					}
					ObjectReference::RingBuffer(rb_id) => {
						source_ringbuffers.entry(*rb_id).or_default().push(flow.id());
					}
					ObjectReference::Series(series_id) => {
						source_series.entry(*series_id).or_default().push(flow.id());
					}
				}
			}

			for sink in &summary.sinks {
				match sink {
					SinkReference::View(view_id) => {
						sink_views.insert(*view_id, flow.id());
					}
				}
			}

			flow_summaries.push(summary);
		}

		let dependencies = self.find_flow_dependencies(&flow_summaries, &sink_views, &lookup_views);

		FlowDependencyGraph {
			flows: flow_summaries,
			dependencies,
			source_tables,
			source_views,
			source_ringbuffers,
			source_series,
			sink_views,
			lookup_views,
			exact_lookup_views,
			emit_lookup_views,
			from_views,
		}
	}

	fn find_flow_dependencies(
		&self,
		summaries: &[FlowSummary],
		sink_views: &BTreeMap<ViewId, FlowId>,
		lookup_views: &BTreeMap<ViewId, Vec<FlowId>>,
	) -> Vec<FlowDependency> {
		let mut dependencies = Vec::new();
		let lookups_by_flow = lookups_by_flow(lookup_views);

		for flow_summary in summaries {
			let source_views = flow_summary.sources.iter().filter_map(|source| match source {
				ObjectReference::View(view_id) => Some(view_id),
				_ => None,
			});
			let read_views =
				source_views.chain(lookups_by_flow.get(&flow_summary.id).into_iter().flatten());
			for view_id in read_views {
				if let Some(&producer_flow_id) = sink_views.get(view_id)
					&& producer_flow_id != flow_summary.id
				{
					dependencies.push(FlowDependency {
						source_flow: producer_flow_id,
						target_flow: flow_summary.id,
						via_view: *view_id,
					});
				}
			}
		}

		dependencies
	}

	pub fn get_flow_producing_view(
		&self,
		dependency_graph: &FlowDependencyGraph,
		view_id: ViewId,
	) -> Option<FlowId> {
		dependency_graph.sink_views.get(&view_id).copied()
	}

	pub fn flows(&self) -> &[FlowDag] {
		&self.flows
	}

	pub fn clear(&mut self) {
		self.flows.clear();
		self.dependency_graph = FlowDependencyGraph {
			flows: Vec::new(),
			dependencies: Vec::new(),
			source_tables: BTreeMap::new(),
			source_views: BTreeMap::new(),
			source_ringbuffers: BTreeMap::new(),
			source_series: BTreeMap::new(),
			sink_views: BTreeMap::new(),
			lookup_views: BTreeMap::new(),
			exact_lookup_views: BTreeMap::new(),
			emit_lookup_views: BTreeMap::new(),
			from_views: BTreeMap::new(),
		};
	}
}

impl Default for FlowGraphAnalyzer {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
pub mod tests;
