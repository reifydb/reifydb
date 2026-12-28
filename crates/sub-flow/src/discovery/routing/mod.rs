// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	iter::once,
};

use reifydb_core::interface::operator::FlowCheckpoint;
use reifydb_flow::analyzer::FlowDependencyGraph;
use reifydb_model::interface::catalog::{flow::FlowId, id::object::ViewId, object::ObjectId, view::ViewKind};
use rustc_hash::{FxHashMap, FxHashSet};

pub fn flow_completeness_objects(
	graph: &FlowDependencyGraph,
	flow: FlowId,
	closure: &BTreeMap<ViewId, BTreeSet<ObjectId>>,
) -> Option<BTreeSet<u64>> {
	let mut admitted: Option<BTreeSet<u64>> = None;
	for (view_id, producer) in &graph.sink_views {
		if *producer != flow {
			continue;
		}
		let objects = closure.get(view_id)?;
		admitted.get_or_insert_with(BTreeSet::new).extend(objects.iter().map(|object| object.to_u64()));
	}
	admitted
}

pub fn flow_upstreams(
	graph: &FlowDependencyGraph,
	flow: FlowId,
	view_kind: &dyn Fn(ViewId) -> Option<ViewKind>,
) -> FxHashMap<FlowId, FxHashSet<ObjectId>> {
	let mut upstreams: FxHashMap<FlowId, FxHashSet<ObjectId>> = FxHashMap::default();
	for (view_id, consumer_flows) in &graph.source_views {
		if !consumer_flows.contains(&flow) {
			continue;
		}
		if view_kind(*view_id) == Some(ViewKind::Transactional) {
			continue;
		}
		let Some(producer) = graph.sink_views.get(view_id) else {
			continue;
		};
		upstreams.entry(*producer).or_default().insert(ObjectId::View(*view_id));
	}
	for (view_id, consumer_flows) in &graph.lookup_views {
		if !consumer_flows.contains(&flow) {
			continue;
		}
		if view_kind(*view_id) == Some(ViewKind::Transactional) {
			continue;
		}
		let Some(producer) = graph.sink_views.get(view_id) else {
			continue;
		};
		if *producer == flow {
			continue;
		}
		upstreams.entry(*producer).or_default();
	}
	upstreams
}

pub fn lookup_producers(graph: &FlowDependencyGraph, flow: FlowId) -> BTreeMap<ViewId, FlowId> {
	graph.exact_lookup_views
		.iter()
		.chain(&graph.emit_lookup_views)
		.filter(|(_, consumer_flows)| consumer_flows.contains(&flow))
		.filter_map(|(view_id, _)| graph.sink_views.get(view_id).map(|producer| (*view_id, *producer)))
		.filter(|(_, producer)| *producer != flow)
		.collect()
}

pub fn flow_source_objects(
	graph: &FlowDependencyGraph,
	flow: FlowId,
	registered: &dyn Fn(FlowId) -> bool,
	view_kind: &dyn Fn(ViewId) -> Option<ViewKind>,
) -> BTreeSet<ObjectId> {
	let mut objects = BTreeSet::new();

	for (table_id, flows) in &graph.source_tables {
		if flows.contains(&flow) {
			objects.insert(ObjectId::Table(*table_id));
		}
	}
	for (view_id, flows) in &graph.source_views {
		if flows.contains(&flow) {
			objects.insert(ObjectId::View(*view_id));
		}
	}
	for (rb_id, flows) in &graph.source_ringbuffers {
		if flows.contains(&flow) {
			objects.insert(ObjectId::RingBuffer(*rb_id));
		}
	}
	for (series_id, flows) in &graph.source_series {
		if flows.contains(&flow) {
			objects.insert(ObjectId::Series(*series_id));
		}
	}

	for (view_id, consumer_flows) in &graph.source_views {
		if !consumer_flows.contains(&flow) {
			continue;
		}
		if view_kind(*view_id) == Some(ViewKind::Transactional) {
			continue;
		}
		let Some(producer_flow_id) = graph.sink_views.get(view_id) else {
			continue;
		};
		if registered(*producer_flow_id) {
			continue;
		}
		for (table_id, flow_ids) in &graph.source_tables {
			if flow_ids.contains(producer_flow_id) {
				objects.insert(ObjectId::Table(*table_id));
			}
		}
		for (rb_id, flow_ids) in &graph.source_ringbuffers {
			if flow_ids.contains(producer_flow_id) {
				objects.insert(ObjectId::RingBuffer(*rb_id));
			}
		}
		for (series_id, flow_ids) in &graph.source_series {
			if flow_ids.contains(producer_flow_id) {
				objects.insert(ObjectId::Series(*series_id));
			}
		}
	}

	objects
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FusedUnit {
	pub head: FlowId,
	pub members: Vec<(FlowId, ViewId)>,
}

impl FusedUnit {
	pub fn flow_ids(&self) -> Vec<FlowId> {
		once(self.head).chain(self.members.iter().map(|(flow, _)| *flow)).collect()
	}
}

pub fn fused_units(
	graph: &FlowDependencyGraph,
	candidates: &BTreeSet<FlowId>,
	view_kind: &dyn Fn(ViewId) -> Option<ViewKind>,
) -> Vec<FusedUnit> {
	let mut parent_of: BTreeMap<FlowId, (FlowId, ViewId)> = BTreeMap::new();
	for child in candidates {
		let Some(view) = sole_view_source(graph, *child) else {
			continue;
		};
		if view_kind(view) != Some(ViewKind::Deferred) {
			continue;
		}
		let Some(parent) = graph.sink_views.get(&view).copied() else {
			continue;
		};
		if parent == *child || !candidates.contains(&parent) {
			continue;
		}
		if graph.source_views.get(&view).is_none_or(|consumers| consumers.as_slice() != [*child]) {
			continue;
		}
		parent_of.insert(*child, (parent, view));
	}
	let child_of: BTreeMap<FlowId, (FlowId, ViewId)> =
		parent_of.iter().map(|(child, (parent, view))| (*parent, (*child, *view))).collect();

	let mut units = Vec::new();
	for head in candidates {
		if parent_of.contains_key(head) || !child_of.contains_key(head) {
			continue;
		}
		let mut unit = FusedUnit {
			head: *head,
			members: Vec::new(),
		};
		let mut produced: BTreeSet<ViewId> = produced_by(graph, *head);
		let mut tail = *head;
		while let Some((child, view)) = child_of.get(&tail).copied() {
			let looks_up_inside = graph.lookup_views.iter().any(|(looked_up, consumers)| {
				consumers.contains(&child) && produced.contains(looked_up)
			});
			if looks_up_inside {
				break;
			}
			unit.members.push((child, view));
			produced.extend(produced_by(graph, child));
			tail = child;
		}
		if !unit.members.is_empty() {
			units.push(unit);
		}
	}
	units
}

pub fn recorded_units(graph: &FlowDependencyGraph, heads: &BTreeMap<FlowId, FlowId>) -> Vec<FusedUnit> {
	let mut units = Vec::new();
	for head in heads.values().copied().collect::<BTreeSet<FlowId>>() {
		let mut left: BTreeSet<FlowId> =
			heads.iter().filter(|(_, named)| **named == head).map(|(member, _)| *member).collect();
		let mut unit = FusedUnit {
			head,
			members: Vec::new(),
		};
		let mut tail = head;
		while let Some((member, view)) = produced_by(graph, tail).into_iter().find_map(|view| {
			let readers = graph.source_views.get(&view)?;
			readers.iter().find(|reader| left.contains(reader)).map(|reader| (*reader, view))
		}) {
			left.remove(&member);
			unit.members.push((member, view));
			tail = member;
		}
		if let Some(member) = left.first() {
			panic!(
				"flow {} is recorded in the unit of flow {}, but no view of that unit feeds it",
				member.0, head.0
			);
		}
		units.push(unit);
	}
	units
}

pub fn units_at_start(
	graph: &FlowDependencyGraph,
	checkpoints: &BTreeMap<FlowId, Option<FlowCheckpoint>>,
	view_kind: &dyn Fn(ViewId) -> Option<ViewKind>,
) -> Vec<FusedUnit> {
	let heads: BTreeMap<FlowId, FlowId> = checkpoints
		.iter()
		.filter_map(|(flow, checkpoint)| checkpoint.and_then(|at| at.head).map(|head| (*flow, head)))
		.collect();
	let never_ran: BTreeSet<FlowId> =
		checkpoints.iter().filter(|(_, checkpoint)| checkpoint.is_none()).map(|(flow, _)| *flow).collect();
	let mut units = recorded_units(graph, &heads);
	units.extend(fused_units(graph, &never_ran, view_kind));
	units
}

pub fn unit_upstreams(
	graph: &FlowDependencyGraph,
	unit: &FusedUnit,
	view_kind: &dyn Fn(ViewId) -> Option<ViewKind>,
) -> FxHashMap<FlowId, FxHashSet<ObjectId>> {
	let inside: BTreeSet<FlowId> = unit.flow_ids().into_iter().collect();
	let mut upstreams: FxHashMap<FlowId, FxHashSet<ObjectId>> = FxHashMap::default();
	for member in &inside {
		for (producer, objects) in flow_upstreams(graph, *member, view_kind) {
			if inside.contains(&producer) {
				continue;
			}
			upstreams.entry(producer).or_default().extend(objects);
		}
	}
	upstreams
}

pub fn unit_lookup_producers(graph: &FlowDependencyGraph, unit: &FusedUnit) -> BTreeMap<ViewId, FlowId> {
	let mut producers = BTreeMap::new();
	for member in unit.flow_ids() {
		producers.extend(lookup_producers(graph, member));
	}
	producers
}

pub fn collapsing_flows(graph: &FlowDependencyGraph) -> BTreeSet<FlowId> {
	let mut collapsing: BTreeSet<FlowId> =
		graph.flows.iter().filter(|flow| flow.collapsible_operators).map(|flow| flow.id).collect();
	loop {
		let refused: BTreeSet<FlowId> = graph
			.sink_views
			.iter()
			.filter(|(_, producer)| collapsing.contains(producer))
			.filter(|(view, _)| {
				graph.exact_lookup_views.get(view).is_some_and(|readers| !readers.is_empty())
					|| graph.from_views.get(view).is_some_and(|readers| {
						readers.iter().any(|reader| !collapsing.contains(reader))
					})
			})
			.map(|(_, producer)| *producer)
			.collect();
		if refused.is_empty() {
			return collapsing;
		}
		for flow in refused {
			collapsing.remove(&flow);
		}
	}
}

pub fn unit_collapses(collapsing: &BTreeSet<FlowId>, unit: &FusedUnit) -> bool {
	unit.flow_ids().iter().all(|flow| collapsing.contains(flow))
}

fn produced_by(graph: &FlowDependencyGraph, flow: FlowId) -> BTreeSet<ViewId> {
	graph.sink_views.iter().filter(|(_, producer)| **producer == flow).map(|(view, _)| *view).collect()
}

fn sole_view_source(graph: &FlowDependencyGraph, flow: FlowId) -> Option<ViewId> {
	let tables = graph.source_tables.values().filter(|flows| flows.contains(&flow)).count();
	let ringbuffers = graph.source_ringbuffers.values().filter(|flows| flows.contains(&flow)).count();
	let series = graph.source_series.values().filter(|flows| flows.contains(&flow)).count();
	let views: Vec<ViewId> =
		graph.source_views.iter().filter(|(_, flows)| flows.contains(&flow)).map(|(view, _)| *view).collect();
	match (tables + ringbuffers + series, views.as_slice()) {
		(0, [view]) => Some(*view),
		_ => None,
	}
}

#[cfg(test)]
mod tests;
