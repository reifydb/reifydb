// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_model::interface::resolved::object::ResolvedObject;
use reifydb_rql_expression::{Expression, constant::ConstantExpression};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_value::value::constraint::Constraint;

use crate::nodes::{
	AggregateNode, ApplyNode, AssertNode, CallFunctionNode, ChangesNode, DictionaryScanNode, DistinctNode,
	EnvironmentNode, ExtendNode, FilterNode, GateNode, GeneratorNode, IndexScanNode, InlineDataNode, JoinInnerNode,
	JoinLeftNode, JoinNaturalNode, LookupNode, MapNode, PartitionParameterScanNode, PatchNode, QueueScanNode,
	RemoteScanNode, ReturningNode, ReturningScanNode, RingBufferScanNode, RowPointLookupNode, RowRangeScanNode,
	RunTestsNode, SeriesParameterScanNode, SeriesScanNode, SortNode, TableScanNode, TableVirtualScanNode, TakeNode,
	UnionQueryNode, VariableNode, ViewScanNode, WindowNode, access::PendingAccessNode,
};

#[derive(Debug, Clone, PartialEq)]
pub enum QueryPlan {
	RemoteScan(RemoteScanNode),
	TableScan(TableScanNode),
	TableVirtualScan(TableVirtualScanNode),
	ViewScan(ViewScanNode),
	RingBufferScan(RingBufferScanNode),
	DictionaryScan(DictionaryScanNode),
	SeriesScan(SeriesScanNode),
	QueueScan(QueueScanNode),
	IndexScan(IndexScanNode),

	RowPointLookup(RowPointLookupNode),

	RowRangeScan(RowRangeScanNode),

	PartitionParameterScan(PartitionParameterScanNode),

	SeriesParameterScan(SeriesParameterScanNode),

	PendingAccess(PendingAccessNode),

	Aggregate(AggregateNode),
	Assert(AssertNode),
	Distinct(DistinctNode),
	Changes(ChangesNode),
	Filter(FilterNode),
	Gate(GateNode),
	JoinInner(JoinInnerNode),
	JoinLeft(JoinLeftNode),
	JoinNatural(JoinNaturalNode),
	Lookup(LookupNode),
	Union(UnionQueryNode),
	Take(TakeNode),
	Sort(SortNode),
	Map(MapNode),
	Extend(ExtendNode),
	Patch(PatchNode),
	Apply(ApplyNode),
	InlineData(InlineDataNode),
	Generator(GeneratorNode),
	Window(WindowNode),

	Variable(VariableNode),
	ReturningScan(ReturningScanNode),
	Returning(ReturningNode),
	Environment(EnvironmentNode),

	RunTests(RunTestsNode),

	CallFunction(CallFunctionNode),

	SharedInput,

	SharedWindow,
}

impl QueryPlan {
	pub fn name(&self) -> &'static str {
		match self {
			QueryPlan::RemoteScan(_) => "remote_scan",
			QueryPlan::TableScan(_) => "table_scan",
			QueryPlan::TableVirtualScan(_) => "table_virtual_scan",
			QueryPlan::ViewScan(_) => "view_scan",
			QueryPlan::RingBufferScan(_) => "ring_buffer_scan",
			QueryPlan::DictionaryScan(_) => "dictionary_scan",
			QueryPlan::SeriesScan(_) => "series_scan",
			QueryPlan::QueueScan(_) => "queue_scan",
			QueryPlan::IndexScan(_) => "index_scan",
			QueryPlan::RowPointLookup(_) => "row_point_lookup",
			QueryPlan::RowRangeScan(_) => "row_range_scan",
			QueryPlan::PartitionParameterScan(_) => "partition_parameter_scan",
			QueryPlan::SeriesParameterScan(_) => "series_parameter_scan",
			QueryPlan::PendingAccess(_) => "pending_access",
			QueryPlan::Aggregate(_) => "aggregate",
			QueryPlan::Assert(_) => "assert",
			QueryPlan::Distinct(_) => "distinct",
			QueryPlan::Changes(_) => "changes",
			QueryPlan::Filter(_) => "filter",
			QueryPlan::Gate(_) => "gate",
			QueryPlan::JoinInner(_) => "join",
			QueryPlan::JoinLeft(_) => "join",
			QueryPlan::JoinNatural(_) => "join",
			QueryPlan::Lookup(_) => "lookup",
			QueryPlan::Union(_) => "union",
			QueryPlan::Take(_) => "take",
			QueryPlan::Sort(_) => "sort",
			QueryPlan::Map(_) => "map",
			QueryPlan::Extend(_) => "extend",
			QueryPlan::Patch(_) => "patch",
			QueryPlan::Apply(_) => "apply",
			QueryPlan::InlineData(_) => "inline_data",
			QueryPlan::Generator(_) => "generator",
			QueryPlan::Window(_) => "window",
			QueryPlan::Variable(_) => "variable",
			QueryPlan::ReturningScan(_) => "returning_scan",
			QueryPlan::Returning(_) => "returning",
			QueryPlan::Environment(_) => "environment",
			QueryPlan::RunTests(_) => "run_tests",
			QueryPlan::CallFunction(_) => "call_function",
			QueryPlan::SharedInput => "shared_input",
			QueryPlan::SharedWindow => "shared_window",
		}
	}
}

pub fn extract_resolved_source(plan: &QueryPlan) -> Option<ResolvedObject> {
	match plan {
		QueryPlan::TableScan(node) => Some(ResolvedObject::Table(node.source.clone())),
		QueryPlan::ViewScan(node) => Some(ResolvedObject::View(node.source.clone())),
		QueryPlan::RingBufferScan(node) => Some(ResolvedObject::RingBuffer(node.source.clone())),
		QueryPlan::DictionaryScan(node) => Some(ResolvedObject::Dictionary(node.source.clone())),
		QueryPlan::SeriesScan(node) => Some(ResolvedObject::Series(node.source.clone())),
		QueryPlan::QueueScan(node) => Some(ResolvedObject::Queue(node.source.clone())),
		QueryPlan::RemoteScan(_) => None,
		QueryPlan::Filter(node) => extract_resolved_source(&node.input),
		QueryPlan::Assert(node) => node.input.as_ref().and_then(|p| extract_resolved_source(p)),
		QueryPlan::Map(node) => node
			.input
			.as_ref()
			.and_then(|p| extract_resolved_source(p))
			.filter(|source| keeps_enum_columns(&node.map, source)),
		QueryPlan::Patch(node) => node
			.input
			.as_ref()
			.and_then(|p| extract_resolved_source(p))
			.filter(|source| writes_enums_by_name(&node.assignments, source)),
		QueryPlan::Extend(node) => node.input.as_ref().and_then(|p| extract_resolved_source(p)),
		QueryPlan::Take(node) => extract_resolved_source(&node.input),
		QueryPlan::Sort(node) => extract_resolved_source(&node.input),
		_ => None,
	}
}

fn keeps_enum_columns(map: &[Expression], source: &ResolvedObject) -> bool {
	let mut kept: HashMap<String, bool> = HashMap::new();
	for expr in map {
		let label = display_label(expr);
		let reads = reads_column(expr, label.text());
		*kept.entry(label.text().to_string()).or_insert(true) &= reads;
	}
	source.columns()
		.iter()
		.filter(|column| matches!(column.constraint.constraint(), Some(Constraint::SumType(_))))
		.all(|tag| kept.get(tag.name.as_str()) == Some(&true))
}

fn writes_enums_by_name(assignments: &[Expression], source: &ResolvedObject) -> bool {
	let is_enum = |label: &str| {
		source.columns().iter().any(|column| {
			matches!(column.constraint.constraint(), Some(Constraint::SumType(_)))
				&& column.name.strip_suffix("_tag") == Some(label)
		})
	};
	assignments.iter().all(|assignment| {
		let Expression::Alias(alias) = assignment else {
			return true;
		};
		!is_enum(alias.alias.0.text())
			|| matches!(
				alias.expression.as_ref(),
				Expression::Constant(ConstantExpression::Text { .. } | ConstantExpression::None { .. })
					| Expression::Parameter(_) | Expression::Variable(_)
			)
	})
}

fn reads_column(expr: &Expression, name: &str) -> bool {
	match expr {
		Expression::Column(column) => column.0.name.text() == name,
		Expression::Alias(alias) => reads_column(&alias.expression, name),
		_ => false,
	}
}
