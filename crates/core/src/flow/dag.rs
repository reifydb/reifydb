// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::btree_map, ops::Deref, slice::Iter, sync::Arc};

use reifydb_value::error::ValueError;

use super::{
	graph::DirectedGraph,
	operator::{FlowNode, OperatorDef},
};
use crate::{
	interface::catalog::{
		flow::{FlowEdge, FlowId, OperatorId},
		id::object::ViewId,
	},
	internal,
	operator_with::MemberWith,
};

#[derive(Debug, Clone, PartialEq)]
pub struct FlowDag {
	inner: Arc<Inner>,
}

#[derive(Debug, PartialEq)]
pub struct Inner {
	pub id: FlowId,
	pub graph: DirectedGraph<FlowNode>,
	pub order: Vec<OperatorId>,
	pub ephemeral: bool,
}

impl Deref for FlowDag {
	type Target = Inner;

	fn deref(&self) -> &Self::Target {
		&self.inner
	}
}

#[derive(Debug)]
pub struct FlowBuilder {
	id: FlowId,
	graph: DirectedGraph<FlowNode>,
	ephemeral: bool,
}

impl FlowBuilder {
	pub fn new(id: impl Into<FlowId>) -> Self {
		Self {
			id: id.into(),
			graph: DirectedGraph::new(),
			ephemeral: false,
		}
	}

	pub fn id(&self) -> FlowId {
		self.id
	}

	pub fn ephemeral(&mut self) -> &mut Self {
		self.ephemeral = true;
		self
	}

	pub fn add_node(&mut self, node: FlowNode) -> OperatorId {
		let node_id = node.id;
		self.graph.add_node(node_id, node);
		node_id
	}

	pub fn add_edge(&mut self, edge: FlowEdge) -> Result<(), ValueError> {
		let source = edge.source;
		let target = edge.target;

		if self.graph.get_node(&source).is_none() {
			return Err(ValueError(Box::new(internal!(
				"Flow edge references missing source node {:?}",
				source
			))));
		}
		if self.graph.get_node(&target).is_none() {
			return Err(ValueError(Box::new(internal!(
				"Flow edge references missing target node {:?}",
				target
			))));
		}

		self.graph.add_edge(edge);

		if let Some(from_node) = self.graph.get_node_mut(&source) {
			from_node.outputs.push(target);
		}

		if let Some(to_node) = self.graph.get_node_mut(&target) {
			to_node.inputs.push(source);
		}

		Ok(())
	}

	pub fn build(self) -> FlowDag {
		let order = self.graph.topological_sort();
		FlowDag {
			inner: Arc::new(Inner {
				id: self.id,
				graph: self.graph,
				order,
				ephemeral: self.ephemeral,
			}),
		}
	}
}

impl FlowDag {
	pub fn builder(id: impl Into<FlowId>) -> FlowBuilder {
		FlowBuilder::new(id)
	}

	pub fn id(&self) -> FlowId {
		self.inner.id
	}

	pub fn topological_order(&self) -> &[OperatorId] {
		&self.inner.order
	}

	pub fn get_operator(&self, node_id: &OperatorId) -> Option<&FlowNode> {
		self.inner.graph.get_node(node_id)
	}

	pub fn get_operator_ids(&self) -> OperatorIds<'_> {
		OperatorIds {
			nodes: self.inner.graph.nodes(),
		}
	}

	pub fn state_ids(&self) -> StateIds<'_> {
		StateIds {
			nodes: self.inner.graph.nodes(),
			operator: None,
			members: [].iter(),
		}
	}

	pub fn sink_views(&self) -> SinkViews<'_> {
		let operators = self.get_operator_ids();
		SinkViews {
			dag: self,
			operators,
		}
	}

	pub fn node_count(&self) -> usize {
		self.inner.graph.node_count()
	}

	pub fn edge_count(&self) -> usize {
		self.inner.graph.edge_count()
	}

	pub fn ticks(&self) -> bool {
		self.get_operator_ids().any(|id| self.get_operator(&id).is_some_and(|n| n.ty.ticks()))
	}

	pub fn has_timed_source(&self) -> bool {
		self.get_operator_ids().any(|id| self.get_operator(&id).is_some_and(|n| n.ty.declares_time()))
	}
}

pub struct OperatorIds<'dag> {
	nodes: btree_map::Iter<'dag, OperatorId, FlowNode>,
}

impl Iterator for OperatorIds<'_> {
	type Item = OperatorId;

	fn next(&mut self) -> Option<OperatorId> {
		self.nodes.next().map(|(id, _)| *id)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.nodes.size_hint()
	}
}

pub struct StateIds<'dag> {
	nodes: btree_map::Iter<'dag, OperatorId, FlowNode>,
	operator: Option<OperatorId>,
	members: Iter<'dag, MemberWith>,
}

impl Iterator for StateIds<'_> {
	type Item = OperatorId;

	fn next(&mut self) -> Option<OperatorId> {
		loop {
			if let Some(id) = self.operator.take() {
				return Some(id);
			}
			if let Some(member) = self.members.next() {
				return Some(member.state);
			}
			let (id, node) = self.nodes.next()?;
			self.operator = Some(*id);
			self.members = node.ty.members().iter();
		}
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let lower = self.members.len().saturating_add(usize::from(self.operator.is_some()));
		match self.nodes.len() {
			0 => (lower, Some(lower)),
			_ => (lower, None),
		}
	}
}

pub struct SinkViews<'dag> {
	dag: &'dag FlowDag,
	operators: OperatorIds<'dag>,
}

impl Iterator for SinkViews<'_> {
	type Item = ViewId;

	fn next(&mut self) -> Option<ViewId> {
		let dag = self.dag;
		self.operators.find_map(|id| match dag.get_operator(&id).map(|operator| &operator.ty) {
			Some(OperatorDef::SinkTableView {
				view,
				..
			})
			| Some(OperatorDef::SinkRingBufferView {
				view,
				..
			})
			| Some(OperatorDef::SinkSeriesView {
				view,
				..
			})
			| Some(OperatorDef::SinkQueueView {
				view,
			}) => Some(*view),
			_ => None,
		})
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.operators.size_hint();
		(0, upper)
	}
}
