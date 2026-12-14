// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod config;
mod sink;
mod source;
mod transform;

use std::{collections::BTreeSet, mem, sync::Arc};

use reifydb_codec::row::layout::{LayoutColumn, RowLayout};
use reifydb_core::{
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::catalog::{
		flow::{FlowId, OperatorId},
		id::object::ViewId,
		object::ObjectId,
	},
	internal_err,
};
use reifydb_flow::{
	context::FlowContext,
	error::FlowGraphError,
	operator::source::decoded_layout,
	time_domain::{check_join_drop_requirements, check_window_time_requirements},
};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{error::ValueError, reifydb_assertions};
use tracing::{info, instrument};

use crate::{
	engine::FlowEngineInner,
	operator::BoxedHostOperator,
	timer::{TimerDue, wheel::TimerWheel},
};

impl FlowEngineInner {
	#[instrument(name = "flow::register", level = "info", skip(self, txn), fields(flow_id = ?flow.id))]
	pub fn register(&mut self, txn: &mut CommandTransaction, flow: FlowDag) -> Result<(), ValueError> {
		self.register_with_transaction(&mut Transaction::Command(txn), flow)
	}

	#[instrument(name = "flow::register_with_transaction", level = "info", skip(self, txn), fields(flow_id = ?flow.id))]
	pub fn register_with_transaction(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: FlowDag,
	) -> Result<(), ValueError> {
		reifydb_assertions! {
			assert!(!self.flows.contains_key(&flow.id), "Flow already registered");
			assert!(
				self.flows.values().all(|registered| registered.ephemeral == flow.ephemeral),
				"an engine holding both durable and ephemeral flows keys two different operators \
				 under the same flow and operator id, and dropping one takes the other's state"
			);
		}

		check_window_time_requirements(&self.catalog, txn, &flow)?;
		check_join_drop_requirements(&self.catalog, txn, &flow)?;

		if !flow.has_timed_source() {
			info!(
				flow_id = flow.id.0,
				"no temporal sources; no timers will fire and no window can seal in this flow, so its \
				 rows propagate but never age"
			);
		}

		let store = self.substrate.operators.as_ref().expect("flow engine was built without an operator store");
		let mut armed: Vec<TimerDue> = Vec::new();
		for operator_id in flow.get_operator_ids() {
			if let Some(due) = TimerWheel::next_due_stored(operator_id, store)? {
				armed.push(due);
			}
		}

		let mut added: Vec<OperatorId> = Vec::new();
		let ctx = Arc::new(FlowContext::default());
		for operator_id in flow.topological_order() {
			let operator = flow.get_operator(operator_id).unwrap();
			if let Err(err) = self.add(txn, &flow, operator, &ctx) {
				for id in &added {
					self.operators.remove(&(flow.id, *id));
					self.durable_sinks.remove(&(flow.id, *id));
				}
				for entries in self.sources.values_mut() {
					entries.retain(|(fid, _)| *fid != flow.id);
				}
				self.sources.retain(|_, v| !v.is_empty());
				for entries in self.lookup_sources.values_mut() {
					entries.retain(|(fid, _)| *fid != flow.id);
				}
				self.lookup_sources.retain(|_, v| !v.is_empty());
				for entries in self.sinks.values_mut() {
					entries.retain(|(fid, _)| *fid != flow.id);
				}
				self.sinks.retain(|_, v| !v.is_empty());
				self.sinks_by_flow.remove(&flow.id);
				return Err(err);
			}
			added.push(*operator_id);
		}

		self.mark_untimed_view_sources(txn, &flow)?;
		self.timers.rebuild(flow.id, armed);

		self.analyzer.add(flow.clone());
		self.flows.insert(flow.id, flow.clone());

		Ok(())
	}

	fn mark_untimed_view_sources(&mut self, txn: &mut Transaction<'_>, flow: &FlowDag) -> Result<(), ValueError> {
		let mut reads: Vec<(OperatorId, ViewId)> = flow
			.get_operator_ids()
			.filter_map(|id| match flow.get_operator(&id).map(|node| &node.ty) {
				Some(OperatorDef::SourceView {
					view,
				}) => Some((id, *view)),
				_ => None,
			})
			.collect();
		for (object, registrations) in &self.lookup_sources {
			if let ObjectId::View(view) = object {
				reads.extend(registrations
					.iter()
					.filter(|(registered, _)| *registered == flow.id)
					.map(|(_, operator)| (*operator, *view)));
			}
		}
		if reads.is_empty() {
			return Ok(());
		}
		let dags = self.catalog.list_flow_dags_asc(&mut txn.reborrow())?;
		for (operator, view) in reads {
			if !view_is_timed(view, &dags, &mut BTreeSet::new()) {
				self.untimed_sources.insert((flow.id, operator));
			}
		}
		Ok(())
	}

	#[instrument(name = "flow::add", level = "debug", skip(self, txn, flow, ctx), fields(flow_id = ?flow.id, operator_id = ?operator.id, node_type = ?mem::discriminant(&operator.ty)))]
	pub fn add(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator: &FlowNode,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		let operator_id = operator.id;
		let inputs = operator.inputs.clone();

		match operator.ty.clone() {
			OperatorDef::SinkTableView {
				view,
			} => {
				reifydb_assertions! {
					assert!(!self.durable_sinks.contains_key(&(flow.id, operator_id)), "Operator already registered");
				}
				self.add_sink_table_view(txn, flow, operator_id, &inputs, view)
			}
			OperatorDef::SinkRingBufferView {
				view,
				capacity,
			} => {
				reifydb_assertions! {
					assert!(!self.durable_sinks.contains_key(&(flow.id, operator_id)), "Operator already registered");
				}
				self.add_sink_ringbuffer_view(txn, flow, operator_id, &inputs, view, capacity)
			}
			OperatorDef::SinkSeriesView {
				view,
				key,
			} => {
				reifydb_assertions! {
					assert!(!self.durable_sinks.contains_key(&(flow.id, operator_id)), "Operator already registered");
				}
				self.add_sink_series_view(txn, flow, operator_id, &inputs, view, key)
			}
			OperatorDef::SinkQueueView {
				view,
			} => {
				reifydb_assertions! {
					assert!(!self.durable_sinks.contains_key(&(flow.id, operator_id)), "Operator already registered");
				}
				self.add_sink_queue_view(txn, flow, operator_id, &inputs, view)
			}
			_ => self.add_core(txn, flow, operator, ctx),
		}
	}

	#[instrument(name = "flow::add_core", level = "debug", skip(self, txn, flow, ctx), fields(flow_id = ?flow.id, operator_id = ?operator.id, node_type = ?mem::discriminant(&operator.ty)))]
	pub fn add_core(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator: &FlowNode,
		ctx: &Arc<FlowContext>,
	) -> Result<(), ValueError> {
		reifydb_assertions! {
			assert!(!self.operators.contains_key(&(flow.id, operator.id)), "Operator already registered");
		}
		let flow_id = flow.id;
		let operator = operator.clone();
		let operator_id = operator.id;
		let members = operator.ty.members().len();
		if members > 0 && members != operator.outputs.len() {
			return internal_err!(
				"operator {} declares {} members but has {} children",
				operator_id.0,
				members,
				operator.outputs.len()
			);
		}
		let inputs = operator.inputs;

		match operator.ty {
			OperatorDef::SourceInlineData {
				..
			} => unimplemented!(),
			OperatorDef::SourceTable {
				table,
				..
			} => self.add_source_table(txn, flow, operator_id, table)?,
			OperatorDef::SourceView {
				view,
			} => self.add_source_view(txn, flow, operator_id, view)?,
			OperatorDef::SourceRingBuffer {
				ringbuffer,
				..
			} => self.add_source_ringbuffer(txn, flow, operator_id, ringbuffer)?,
			OperatorDef::SourceSeries {
				series,
				..
			} => self.add_source_series(txn, flow, operator_id, series)?,
			OperatorDef::SinkTableView {
				..
			} => {
				return Err(ValueError::from(FlowGraphError::UnsupportedNode {
					kind: "SinkTableView",
				}));
			}
			OperatorDef::SinkRingBufferView {
				..
			} => {
				return Err(ValueError::from(FlowGraphError::UnsupportedNode {
					kind: "SinkRingBufferView",
				}));
			}
			OperatorDef::SinkSeriesView {
				..
			} => {
				return Err(ValueError::from(FlowGraphError::UnsupportedNode {
					kind: "SinkSeriesView",
				}));
			}
			OperatorDef::SinkQueueView {
				..
			} => {
				return Err(ValueError::from(FlowGraphError::UnsupportedNode {
					kind: "SinkQueueView",
				}));
			}
			OperatorDef::SinkEphemeralSubscription {
				..
			} => {
				return Err(ValueError::from(FlowGraphError::UnsupportedNode {
					kind: "SinkEphemeralSubscription",
				}));
			}
			OperatorDef::Filter {
				conditions,
			} => self.add_filter(flow_id, operator_id, &inputs, conditions, ctx)?,
			OperatorDef::Gate {
				conditions,
			} => self.add_gate(txn, flow_id, operator_id, &inputs, conditions, ctx)?,
			OperatorDef::Changes {
				with,
			} => self.add_changes(flow_id, operator_id, &inputs, with)?,
			OperatorDef::Map {
				expressions,
			} => self.add_map(txn, flow_id, operator_id, &inputs, expressions, ctx)?,
			OperatorDef::Extend {
				expressions,
			} => self.add_extend(txn, flow_id, operator_id, &inputs, expressions, ctx)?,
			OperatorDef::Sort {
				by: _,
			} => self.add_sort(flow_id, operator_id, &inputs)?,
			OperatorDef::Take {
				limit,
			} => self.add_take(txn, flow_id, operator_id, &inputs, limit)?,
			OperatorDef::Join {
				join_type,
				left,
				right,
				alias,
				natural,
				with,
			} => self.add_join(
				txn,
				flow_id,
				operator_id,
				&inputs,
				join_type,
				left,
				right,
				alias,
				natural,
				with,
				ctx,
			)?,
			OperatorDef::Distinct {
				expressions,
				with,
			} => self.add_distinct(txn, flow_id, operator_id, &inputs, expressions, with, ctx)?,
			OperatorDef::Append {} => self.add_append(flow, flow_id, operator_id, &inputs)?,
			OperatorDef::Apply {
				operator,
				params,
				with,
			} => self.add_apply(flow_id, operator_id, &inputs, operator, params, with)?,
			OperatorDef::Aggregate {
				by,
				map,
				with,
			} => self.add_aggregate(txn, flow_id, operator_id, &inputs, by, map, with)?,
			OperatorDef::Window {
				group_by,
				aggregations,
				with,
			} => self.add_window(txn, flow_id, operator_id, &inputs, group_by, aggregations, with, ctx)?,
			OperatorDef::Lookup {
				join_type,
				right,
				left,
				alias,
				with,
			} => self.add_lookup(
				txn,
				flow_id,
				operator_id,
				&inputs,
				join_type,
				right,
				left,
				alias,
				with,
				ctx,
			)?,
		}

		Ok(())
	}

	fn require_parent(&self, flow_id: FlowId, input: OperatorId) -> Result<&BoxedHostOperator, ValueError> {
		self.operators.get(&(flow_id, input)).ok_or_else(|| {
			ValueError::from(FlowGraphError::ParentOperatorNotFound {
				input: format!("{:?}", input),
			})
		})
	}

	fn parent_layout(&self, flow_id: FlowId, input: OperatorId) -> Result<Option<RowLayout>, ValueError> {
		self.require_parent(flow_id, input)?.output_layout()
	}

	fn decoded_parent_layout(
		&self,
		txn: &mut Transaction<'_>,
		flow_id: FlowId,
		input: OperatorId,
	) -> Result<Option<RowLayout>, ValueError> {
		let Some(layout) = self.parent_layout(flow_id, input)? else {
			return Ok(None);
		};
		let decoded = decoded_layout(&layout.user_layout()?, |id| self.catalog.find_dictionary(txn, id))?;
		let columns = layout
			.columns()
			.iter()
			.map(|column| match decoded.columns().iter().find(|decoded| decoded.name == column.name) {
				Some(decoded) => Ok(LayoutColumn {
					field_type: decoded.field_type.clone(),
					..column.clone()
				}),
				None => Ok(column.clone()),
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Some(RowLayout::new(columns)))
	}
}

fn view_is_timed(view: ViewId, dags: &[FlowDag], visited: &mut BTreeSet<ViewId>) -> bool {
	if !visited.insert(view) {
		return false;
	}
	let producers: Vec<&FlowDag> = dags.iter().filter(|dag| produces(dag, view)).collect();
	if producers.is_empty() {
		return true;
	}
	producers.into_iter().any(|dag| {
		dag.get_operator_ids().filter_map(|id| dag.get_operator(&id)).any(|node| match &node.ty {
			OperatorDef::SourceView {
				view: upstream,
			} => view_is_timed(*upstream, dags, visited),
			ty => ty.declares_time(),
		})
	})
}

fn produces(dag: &FlowDag, view: ViewId) -> bool {
	dag.get_operator_ids().filter_map(|id| dag.get_operator(&id)).any(|node| {
		matches!(
			&node.ty,
			OperatorDef::SinkTableView { view: sink } | OperatorDef::SinkRingBufferView { view: sink, .. } | OperatorDef::SinkSeriesView { view: sink, .. } | OperatorDef::SinkQueueView { view: sink }
				if *sink == view
		)
	})
}

#[cfg(test)]
mod tests;
