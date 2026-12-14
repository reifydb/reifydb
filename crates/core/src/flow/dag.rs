// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter, ops::Deref, sync::Arc};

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

	pub fn get_operator_ids(&self) -> impl Iterator<Item = OperatorId> + '_ {
		self.inner.graph.nodes().map(|e| *e.0)
	}

	pub fn state_ids(&self) -> impl Iterator<Item = OperatorId> + '_ {
		self.inner.graph.nodes().flat_map(|(id, node)| {
			iter::once(*id).chain(node.ty.members().iter().map(|member| member.state))
		})
	}

	pub fn sink_views(&self) -> impl Iterator<Item = ViewId> + '_ {
		self.get_operator_ids().filter_map(|id| match self.get_operator(&id).map(|operator| &operator.ty) {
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
