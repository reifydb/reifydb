// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::once;

use reifydb_catalog::catalog::Catalog;
use reifydb_model::{
	error::diagnostic::{
		ephemeral_subscription::ephemeral_subscription_operation_unsupported,
		flow::{
			flow_dictionary_source_unsupported, flow_queue_source_unsupported,
			flow_remote_source_unsupported, flow_sort_must_be_terminal, flow_source_required,
			flow_window_requires_a_timed_source,
		},
		operation::lookup_outside_deferred_view,
	},
	flow::{
		dag::{FlowBuilder, FlowDag},
		operator::{FlowNode, OperatorDef},
	},
	interface::catalog::{
		flow::{FlowEdge, FlowEdgeId, FlowId, OperatorId},
		id::ephemeral_subscription::EphemeralSubscriptionId,
		view::View,
	},
	internal_err,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_plan::query::QueryPlan;
use reifydb_value::{error::ValueError, fragment::Fragment};

pub mod group;
pub mod operator;
pub mod source;

use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};

use crate::{
	compiler::{
		operator::{
			aggregate::AggregateCompiler, append::AppendCompiler, apply::ApplyCompiler,
			changes::ChangesCompiler, distinct::DistinctCompiler, extend::ExtendCompiler,
			filter::FilterCompiler, gate::GateCompiler, join::JoinCompiler, lookup::LookupCompiler,
			map::MapCompiler, sort::SortCompiler, take::TakeCompiler, window::WindowCompiler,
		},
		source::{
			inline_data::InlineDataCompiler, ringbuffer_scan::RingBufferScanCompiler,
			series_scan::SeriesScanCompiler, table_scan::TableScanCompiler, view_scan::ViewScanCompiler,
		},
	},
	error::FlowGraphError,
};

pub fn compile_flow(
	catalog: &Catalog,
	routines: &Routines,
	txn: &mut AdminTransaction,
	plan: QueryPlan,
	sink: Option<&View>,
	flow_id: FlowId,
) -> Result<FlowDag, ValueError> {
	let compiler = FlowCompiler::new(catalog.clone(), routines.clone(), flow_id);
	compiler.compile(&mut Transaction::Admin(txn), plan, sink)
}

pub fn compile_group_flow(
	catalog: &Catalog,
	routines: &Routines,
	txn: &mut AdminTransaction,
	prefix: QueryPlan,
	members: Vec<(QueryPlan, View)>,
	flow_id: FlowId,
) -> Result<FlowDag, ValueError> {
	let compiler = FlowCompiler::new(catalog.clone(), routines.clone(), flow_id);
	compiler.compile_group(&mut Transaction::Admin(txn), prefix, members)
}

pub fn compile_subscription_flow_ephemeral(
	catalog: &Catalog,
	routines: &Routines,
	txn: &mut Transaction<'_>,
	plan: QueryPlan,
	ephemeral_subscription_id: EphemeralSubscriptionId,
	flow_id: FlowId,
) -> Result<FlowDag, ValueError> {
	let compiler = FlowCompiler::new_ephemeral(catalog.clone(), routines.clone(), flow_id);
	compiler.compile_with_ephemeral_subscription_id(txn, plan, ephemeral_subscription_id)
}

pub(crate) struct FlowCompiler {
	pub(crate) catalog: Catalog,

	pub(crate) routines: Routines,

	builder: FlowBuilder,

	pub(crate) sink: Option<View>,

	shared_input: Option<OperatorId>,

	shared_window: Option<OperatorId>,

	ephemeral: bool,

	local_node_counter: u64,

	local_edge_counter: u64,
}

impl FlowCompiler {
	pub fn new(catalog: Catalog, routines: Routines, flow_id: FlowId) -> Self {
		Self {
			catalog,
			routines,
			builder: FlowDag::builder(flow_id),
			sink: None,
			shared_input: None,
			shared_window: None,
			ephemeral: false,
			local_node_counter: 0,
			local_edge_counter: 0,
		}
	}

	pub fn new_ephemeral(catalog: Catalog, routines: Routines, flow_id: FlowId) -> Self {
		let mut builder = FlowDag::builder(flow_id);
		builder.ephemeral();
		Self {
			catalog,
			routines,
			builder,
			sink: None,
			shared_input: None,
			shared_window: None,
			ephemeral: true,
			local_node_counter: 0,
			local_edge_counter: 0,
		}
	}

	fn next_node_id(&mut self, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		if self.ephemeral {
			self.local_node_counter += 1;
			Ok(OperatorId(self.local_node_counter))
		} else {
			self.catalog.next_operator_id(txn.admin_mut())
		}
	}

	fn next_edge_id(&mut self, txn: &mut Transaction<'_>) -> Result<FlowEdgeId, ValueError> {
		if self.ephemeral {
			self.local_edge_counter += 1;
			Ok(FlowEdgeId(self.local_edge_counter))
		} else {
			self.catalog.next_flow_edge_id(txn.admin_mut())
		}
	}

	pub(crate) fn add_edge(
		&mut self,
		txn: &mut Transaction<'_>,
		from: &OperatorId,
		to: &OperatorId,
	) -> Result<(), ValueError> {
		let edge_id = self.next_edge_id(txn)?;
		let flow_id = self.builder.id();
		self.builder.add_edge(FlowEdge::new(edge_id, flow_id, *from, *to))?;
		Ok(())
	}

	pub(crate) fn add_node(
		&mut self,
		txn: &mut Transaction<'_>,
		node_type: OperatorDef,
	) -> Result<OperatorId, ValueError> {
		let operator_id = self.next_node_id(txn)?;
		self.builder.add_node(FlowNode::new(operator_id, node_type));
		Ok(operator_id)
	}

	pub(crate) fn compile(
		mut self,
		txn: &mut Transaction<'_>,
		plan: QueryPlan,
		sink: Option<&View>,
	) -> Result<FlowDag, ValueError> {
		validate_sort_terminal(&plan)?;
		self.sink = sink.cloned();
		let root_node_id = self.compile_plan(txn, plan)?;

		if let Some(sink_view) = sink {
			self.attach_sink_node(txn, sink_view, &root_node_id)?;
		}

		self.build_validated_flow()
	}

	pub(crate) fn compile_group(
		mut self,
		txn: &mut Transaction<'_>,
		prefix: QueryPlan,
		members: Vec<(QueryPlan, View)>,
	) -> Result<FlowDag, ValueError> {
		if contains_sort(&prefix) {
			return Err(ValueError(Box::new(flow_sort_must_be_terminal())));
		}
		let prefix_node = self.compile_plan(txn, prefix)?;
		self.shared_input = Some(prefix_node);
		for (plan, view) in members {
			validate_sort_terminal(&plan)?;
			self.sink = Some(view.clone());
			let root_node_id = self.compile_plan(txn, plan)?;
			self.attach_sink_node(txn, &view, &root_node_id)?;
		}
		self.build_validated_flow()
	}

	#[inline]
	fn attach_sink_node(
		&mut self,
		txn: &mut Transaction<'_>,
		sink_view: &View,
		root_node_id: &OperatorId,
	) -> Result<(), ValueError> {
		let node_type = match sink_view {
			View::Table(_) => OperatorDef::SinkTableView {
				view: sink_view.id(),
			},
			View::RingBuffer(rb) => OperatorDef::SinkRingBufferView {
				view: sink_view.id(),
				capacity: rb.capacity,
			},
			View::Series(s) => OperatorDef::SinkSeriesView {
				view: sink_view.id(),
				key: s.key.clone(),
			},
			View::Queue(_) => OperatorDef::SinkQueueView {
				view: sink_view.id(),
			},
		};
		let result_node = self.add_node(txn, node_type)?;
		self.add_edge(txn, root_node_id, &result_node)
	}

	#[inline]
	fn build_validated_flow(self) -> Result<FlowDag, ValueError> {
		let flow = self.builder.build();

		if !has_real_source(&flow) {
			return Err(ValueError(Box::new(flow_source_required())));
		}
		validate_temporal_operators(&flow)?;

		Ok(flow)
	}

	pub(crate) fn compile_with_ephemeral_subscription_id(
		mut self,
		txn: &mut Transaction<'_>,
		plan: QueryPlan,
		ephemeral_subscription_id: EphemeralSubscriptionId,
	) -> Result<FlowDag, ValueError> {
		validate_ephemeral_subscription_plan(&plan)?;
		let root_node_id = self.compile_plan(txn, plan)?;

		let result_node = self.add_node(
			txn,
			OperatorDef::SinkEphemeralSubscription {
				subscription: ephemeral_subscription_id,
			},
		)?;

		self.add_edge(txn, &root_node_id, &result_node)?;

		let flow = self.builder.build();

		if !has_real_source(&flow) {
			return Err(ValueError(Box::new(flow_source_required())));
		}
		validate_temporal_operators(&flow)?;

		Ok(flow)
	}

	pub(crate) fn compile_plan(
		&mut self,
		txn: &mut Transaction<'_>,
		plan: QueryPlan,
	) -> Result<OperatorId, ValueError> {
		match plan {
			QueryPlan::IndexScan(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "index scan",
			}
			.into()),
			QueryPlan::TableScan(table_scan) => TableScanCompiler::from(table_scan).compile(self, txn),
			QueryPlan::ViewScan(view_scan) => ViewScanCompiler::from(view_scan).compile(self, txn),
			QueryPlan::InlineData(inline_data) => InlineDataCompiler::from(inline_data).compile(self, txn),
			QueryPlan::Filter(filter) => FilterCompiler::from(filter).compile(self, txn),
			QueryPlan::Gate(gate) => GateCompiler::from(gate).compile(self, txn),
			QueryPlan::Changes(changes) => ChangesCompiler::from(changes).compile(self, txn),
			QueryPlan::Map(map) => MapCompiler::from(map).compile(self, txn),
			QueryPlan::Extend(extend) => ExtendCompiler::from(extend).compile(self, txn),
			QueryPlan::Apply(apply) => ApplyCompiler::from(apply).compile(self, txn),
			QueryPlan::Aggregate(aggregate) => AggregateCompiler::from(aggregate).compile(self, txn),
			QueryPlan::Distinct(distinct) => DistinctCompiler::from(distinct).compile(self, txn),
			QueryPlan::Take(take) => TakeCompiler::try_from(take)?.compile(self, txn),
			QueryPlan::Sort(sort) => SortCompiler::from(sort).compile(self, txn),
			QueryPlan::JoinInner(join) => JoinCompiler::from(join).compile(self, txn),
			QueryPlan::JoinLeft(join) => JoinCompiler::from(join).compile(self, txn),
			QueryPlan::JoinNatural(join) => JoinCompiler::from(join).compile(self, txn),
			QueryPlan::Lookup(lookup) => LookupCompiler::from(lookup).compile(self, txn),
			QueryPlan::Append(append) => AppendCompiler::from(append).compile(self, txn),
			QueryPlan::Patch(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "patch",
			}
			.into()),
			QueryPlan::TableVirtualScan(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "virtual table scan",
			}
			.into()),
			QueryPlan::RingBufferScan(scan) => RingBufferScanCompiler::from(scan).compile(self, txn),
			QueryPlan::Generator(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "generator",
			}
			.into()),
			QueryPlan::Window(window) => WindowCompiler::from(window).compile(self, txn),
			QueryPlan::Variable(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "variable",
			}
			.into()),
			QueryPlan::ReturningScan(_) | QueryPlan::Returning(_) => {
				panic!("Returning plans are not supported in flow graphs");
			}
			QueryPlan::Environment(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "environment",
			}
			.into()),
			QueryPlan::PartitionParameterScan(node) => self.compile_plan(txn, *node.scan),
			QueryPlan::SeriesParameterScan(node) => self.compile_plan(txn, *node.scan),
			QueryPlan::RowPointLookup(node) if node.has_variable_key() => {
				self.compile_plan(txn, *node.fallback)
			}
			QueryPlan::RowPointLookup(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "row point lookup",
			}
			.into()),
			QueryPlan::RowRangeScan(node) if node.has_variable_key() => {
				self.compile_plan(txn, *node.fallback)
			}
			QueryPlan::RowRangeScan(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "row range scan",
			}
			.into()),
			QueryPlan::DictionaryScan(_) => Err(ValueError(Box::new(flow_dictionary_source_unsupported()))),
			QueryPlan::QueueScan(_) => Err(ValueError(Box::new(flow_queue_source_unsupported()))),
			QueryPlan::Assert(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "assert",
			}
			.into()),
			QueryPlan::SeriesScan(series_scan) => SeriesScanCompiler::from(series_scan).compile(self, txn),
			QueryPlan::RemoteScan(_) => Err(ValueError(Box::new(flow_remote_source_unsupported()))),
			QueryPlan::RunTests(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "run tests",
			}
			.into()),
			QueryPlan::CallFunction(_) => Err(FlowGraphError::UnsupportedNode {
				kind: "function call",
			}
			.into()),
			QueryPlan::PendingAccess(_) => {
				panic!("a pending access path reached a flow before the copy step chose it")
			}
			QueryPlan::SharedInput => match self.shared_input {
				Some(operator_id) => Ok(operator_id),
				None => internal_err!("shared input reached without a compiled prefix"),
			},
			QueryPlan::SharedWindow => match self.shared_window {
				Some(operator_id) => Ok(operator_id),
				None => internal_err!("shared window reached without a compiled window node"),
			},
		}
	}
}

fn validate_ephemeral_subscription_plan(plan: &QueryPlan) -> Result<(), ValueError> {
	match plan {
		QueryPlan::Filter(n) => validate_ephemeral_subscription_plan(&n.input),
		QueryPlan::RowPointLookup(n) => validate_ephemeral_subscription_plan(&n.fallback),
		QueryPlan::RowRangeScan(n) => validate_ephemeral_subscription_plan(&n.fallback),
		QueryPlan::PartitionParameterScan(n) => validate_ephemeral_subscription_plan(&n.scan),
		QueryPlan::SeriesParameterScan(n) => validate_ephemeral_subscription_plan(&n.scan),
		QueryPlan::Gate(n) => validate_ephemeral_subscription_plan(&n.input),
		QueryPlan::Take(n) => validate_ephemeral_subscription_plan(&n.input),
		QueryPlan::Distinct(n) => validate_ephemeral_subscription_plan(&n.input),
		QueryPlan::Map(n) => match &n.input {
			Some(input) => validate_ephemeral_subscription_plan(input),
			None => Ok(()),
		},
		QueryPlan::Extend(n) => match &n.input {
			Some(input) => validate_ephemeral_subscription_plan(input),
			None => Ok(()),
		},
		QueryPlan::TableScan(_)
		| QueryPlan::ViewScan(_)
		| QueryPlan::RingBufferScan(_)
		| QueryPlan::SeriesScan(_)
		| QueryPlan::InlineData(_) => Ok(()),
		QueryPlan::Lookup(n) => Err(ValueError(Box::new(lookup_outside_deferred_view(
			n.alias.clone().unwrap_or(Fragment::None),
		)))),
		other => Err(ValueError(Box::new(ephemeral_subscription_operation_unsupported(other.name())))),
	}
}

fn validate_sort_terminal(plan: &QueryPlan) -> Result<(), ValueError> {
	let has_deeper_sort = match plan {
		QueryPlan::Sort(n) => contains_sort(&n.input),
		other => contains_sort(other),
	};
	if has_deeper_sort {
		return Err(ValueError(Box::new(flow_sort_must_be_terminal())));
	}
	Ok(())
}

fn contains_sort(plan: &QueryPlan) -> bool {
	matches!(plan, QueryPlan::Sort(_)) || child_plans(plan).iter().any(|child| contains_sort(child))
}

pub fn child_plans(plan: &QueryPlan) -> Vec<&QueryPlan> {
	match plan {
		QueryPlan::Filter(n) => vec![&n.input],
		QueryPlan::RowPointLookup(n) => vec![&n.fallback],
		QueryPlan::RowRangeScan(n) => vec![&n.fallback],
		QueryPlan::PendingAccess(_) => {
			panic!("a pending access path reached a flow before the copy step chose it")
		}
		QueryPlan::PartitionParameterScan(n) => vec![&n.scan],
		QueryPlan::SeriesParameterScan(n) => vec![&n.scan],
		QueryPlan::Gate(n) => vec![&n.input],
		QueryPlan::Changes(n) => vec![&n.input],
		QueryPlan::Aggregate(n) => vec![&n.input],
		QueryPlan::Distinct(n) => vec![&n.input],
		QueryPlan::Sort(n) => vec![&n.input],
		QueryPlan::Take(n) => vec![&n.input],
		QueryPlan::Map(n) => n.input.as_deref().into_iter().collect(),
		QueryPlan::Extend(n) => n.input.as_deref().into_iter().collect(),
		QueryPlan::Patch(n) => n.input.as_deref().into_iter().collect(),
		QueryPlan::Apply(n) => n.input.as_deref().into_iter().collect(),
		QueryPlan::Assert(n) => n.input.as_deref().into_iter().collect(),
		QueryPlan::Window(n) => n.input.as_deref().into_iter().collect(),
		QueryPlan::JoinInner(n) => vec![&n.left, &n.right],
		QueryPlan::JoinLeft(n) => vec![&n.left, &n.right],
		QueryPlan::JoinNatural(n) => vec![&n.left, &n.right],
		QueryPlan::Lookup(n) => vec![&n.left, &n.right],
		QueryPlan::Append(n) => vec![&n.left, &n.right],
		QueryPlan::Returning(n) => once(&*n.post).chain(n.pre.as_deref()).collect(),
		QueryPlan::RemoteScan(_)
		| QueryPlan::TableScan(_)
		| QueryPlan::TableVirtualScan(_)
		| QueryPlan::ViewScan(_)
		| QueryPlan::RingBufferScan(_)
		| QueryPlan::DictionaryScan(_)
		| QueryPlan::SeriesScan(_)
		| QueryPlan::QueueScan(_)
		| QueryPlan::IndexScan(_)
		| QueryPlan::InlineData(_)
		| QueryPlan::Generator(_)
		| QueryPlan::Variable(_)
		| QueryPlan::ReturningScan(_)
		| QueryPlan::Environment(_)
		| QueryPlan::RunTests(_)
		| QueryPlan::CallFunction(_)
		| QueryPlan::SharedInput
		| QueryPlan::SharedWindow => vec![],
	}
}

fn has_window(flow: &FlowDag) -> bool {
	flow.get_operator_ids().any(|operator_id| {
		flow.get_operator(&operator_id)
			.is_some_and(|operator| matches!(operator.ty, OperatorDef::Window { .. }))
	})
}

fn validate_temporal_operators(flow: &FlowDag) -> Result<(), ValueError> {
	if has_window(flow) && !flow.has_timed_source() {
		return Err(ValueError(Box::new(flow_window_requires_a_timed_source())));
	}
	Ok(())
}

fn has_real_source(flow: &FlowDag) -> bool {
	flow.get_operator_ids().any(|operator_id| {
		if let Some(operator) = flow.get_operator(&operator_id) {
			matches!(
				operator.ty,
				OperatorDef::SourceTable { .. }
					| OperatorDef::SourceView { .. } | OperatorDef::SourceRingBuffer { .. }
					| OperatorDef::SourceSeries { .. }
			)
		} else {
			false
		}
	})
}

pub(crate) trait CompileOperator {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError>;
}
