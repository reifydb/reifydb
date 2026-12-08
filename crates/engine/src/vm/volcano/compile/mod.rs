// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod join;
mod source;
mod transform;
mod vtable;

use std::sync::Arc;

use reifydb_core::{
	error::diagnostic::operation::lookup_outside_deferred_view,
	interface::catalog::{id::index::IndexId, view::ViewStorageKind},
};
use reifydb_evaluate::stack::Variable;
use reifydb_rql::{
	nodes::{
		AggregateNode as RqlAggregateNode, AssertNode as RqlAssertNode, GeneratorNode as RqlGeneratorNode,
		InlineDataNode as RqlInlineDataNode, PartitionParameterScanNode as RqlPartitionParameterScanNode,
		RingBufferScanNode as RqlRingBufferScanNode, RowListLookupNode as RqlRowListLookupNode,
		RowParameterLookupNode as RqlRowParameterLookupNode, RowPointLookupNode as RqlRowPointLookupNode,
		RowRangeScanNode as RqlRowRangeScanNode, SeriesParameterScanNode as RqlSeriesParameterScanNode,
		SeriesScanNode as RqlSeriesScanNode, SortNode as RqlSortNode, TableScanNode as RqlTableScanNode,
		TakeLimit, TakeNode as RqlTakeNode, ViewScanNode as RqlViewScanNode,
	},
	plan::logical::row_predicate::RowPredicate,
	query::QueryPlan as RqlQueryPlan,
};
use reifydb_transaction::transaction::{ScanLayout, Transaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{column_view::ColumnView, partition::ScanPartitions, system_columns::user_columns},
};
use tracing::instrument;

use super::{
	apply_transform::{ApplyTransformNode, UnknownTransformNode},
	run_tests::RunTestsQueryNode,
};
#[cfg(feature = "column")]
use crate::vm::volcano::compile::source::row_store_scan;
#[cfg(feature = "column")]
use crate::vm::volcano::scan::{
	column_series::ColumnSeriesScanNode, column_table::ColumnTableScanNode,
	column_unsupported::UnsupportedColumnScanNode,
};
use crate::{
	error::EngineError,
	vm::volcano::{
		aggregate::AggregateNode,
		append::UnsupportedAppendNode,
		assert::{AssertNode, AssertWithoutInputNode},
		changes::UnsupportedChangesNode,
		compile::source::extract_source_name_from_query,
		distinct::DistinctNode,
		environment::EnvironmentNode,
		filter::FilterNode,
		generator::GeneratorNode,
		inline::InlineDataNode,
		layout::RowLayout,
		lookup::UnsupportedLookupNode,
		partition_parameter::{choose_partition, choose_partitions},
		query::{QueryContext, QueryNode},
		row_lookup::{
			choose_row_lookup, list::RowListLookupNode, point::RowPointLookupNode, range::RowRangeScanNode,
		},
		scan::{
			dictionary::DictionaryScanNode, index::IndexScanNode, queue::QueueScan,
			remote::RemoteFetchNode, ringbuffer::RingBufferScan,
			series::SeriesScanNode as VolcanoSeriesScanNode, table::TableScanNode, view::ViewScanNode,
		},
		series_parameter::choose_series_range,
		sort::SortNode,
		take::TakeNode,
		top_k::TopKNode,
		variable::VariableNode,
		window::UnsupportedWindowNode,
	},
};

#[instrument(name = "volcano::compile", level = "debug", skip_all)]
pub(crate) fn compile<'a>(
	plan: RqlQueryPlan,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile_in(plan, rx, context, Mode::Run)
}

#[derive(Clone, Copy)]
pub(crate) enum Mode<'u> {
	Run,
	Type(&'u Typing<'u>),
}

pub(crate) struct Typing<'u> {
	pub(crate) name: &'u str,
	pub(crate) fragment: &'u Fragment,
}

impl Typing<'_> {
	pub(crate) fn refuse(&self, reason: &str) -> ValueError {
		EngineError::ReturnTypeRequired {
			name: self.name.to_string(),
			reason: reason.to_string(),
			fragment: self.fragment.clone(),
		}
		.into()
	}
}

pub(crate) fn plan_layout<'a>(
	plan: RqlQueryPlan,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	typing: &Typing<'_>,
) -> Result<RowLayout, ValueError> {
	Ok(compile_in(plan, rx, context, Mode::Type(typing))?.layout().clone())
}

fn compile_in<'a>(
	plan: RqlQueryPlan,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	#[cfg(feature = "column")]
	if rx.layout() == ScanLayout::Column
		&& let Some(what) = row_store_scan(&plan)
	{
		return Ok(Box::new(UnsupportedColumnScanNode::new(what)));
	}
	Ok(match plan {
		RqlQueryPlan::Aggregate(RqlAggregateNode {
			by,
			map,
			input,
			..
		}) => {
			let input_node = compile_in(*input, rx, context.clone(), mode)?;
			Box::new(AggregateNode::new(input_node, by, map, context, rx)?)
		}
		RqlQueryPlan::Distinct(node) => {
			let input = compile_in(*node.input, rx, context, mode)?;
			Box::new(DistinctNode::new(input, node.columns)?)
		}

		RqlQueryPlan::Filter(node) => transform::compile_filter(node, rx, context, mode)?,
		RqlQueryPlan::Gate(node) => {
			let input_node = compile_in(*node.input, rx, context.clone(), mode)?;
			Box::new(FilterNode::new(input_node, node.conditions, "gate", context, rx)?)
		}
		RqlQueryPlan::Map(node) => transform::compile_map(node, rx, context, mode)?,
		RqlQueryPlan::Extend(node) => transform::compile_extend(node, rx, context, mode)?,
		RqlQueryPlan::Patch(node) => transform::compile_patch(node, rx, context, mode)?,

		RqlQueryPlan::Sort(RqlSortNode {
			by,
			input,
		}) => {
			let input_node = compile_in(*input, rx, context, mode)?;
			Box::new(SortNode::new(input_node, by)?)
		}
		RqlQueryPlan::Take(RqlTakeNode {
			take,
			input,
		}) => {
			let limit = match take {
				TakeLimit::Literal(n) => n,
				TakeLimit::Variable(ref name) => context
					.symbols
					.get(name)
					.and_then(|var| match var {
						Variable::Columns {
							batch,
						} => user_columns(batch).next().and_then(|(field, array)| {
							ColumnView::try_from((array, field.as_ref()))
								.unwrap_or_else(|err| {
									panic!(
										"TAKE variable ${} must be readable: {}",
										name, err
									)
								})
								.get_value(0)
								.to_usize()
						}),
						_ => None,
					})
					.unwrap_or_else(|| panic!("TAKE variable ${} must be a numeric value", name)),
			};

			if let RqlQueryPlan::Sort(sort_node) = *input {
				let input_node = compile_in(*sort_node.input, rx, context, mode)?;
				return Ok(Box::new(TopKNode::new(input_node, sort_node.by, limit)?));
			}
			let input_node = compile_in(*input, rx, context, mode)?;
			Box::new(TakeNode::new(input_node, limit)?)
		}

		RqlQueryPlan::JoinInner(node) => join::compile_inner_join(node, rx, context, mode)?,
		RqlQueryPlan::JoinLeft(node) => join::compile_left_join(node, rx, context, mode)?,
		RqlQueryPlan::JoinNatural(node) => join::compile_natural_join(node, rx, context, mode)?,
		RqlQueryPlan::Lookup(node) if let Mode::Run = mode => {
			return Err(ValueError(Box::new(lookup_outside_deferred_view(
				node.alias.unwrap_or(Fragment::None),
			))));
		}
		RqlQueryPlan::Lookup(node) => {
			Box::new(UnsupportedLookupNode::new(node.alias.unwrap_or(Fragment::None)))
		}

		RqlQueryPlan::Assert(RqlAssertNode {
			conditions,
			input,
			message,
		}) => {
			if let Some(input) = input {
				let input_node = compile_in(*input, rx, context.clone(), mode)?;
				Box::new(AssertNode::new(input_node, conditions, message, context)?)
			} else {
				Box::new(AssertWithoutInputNode::new(conditions, message, context)?)
			}
		}

		RqlQueryPlan::TableScan(node) => match rx.layout() {
			ScanLayout::Row => {
				Box::new(TableScanNode::new(node.source.clone(), node.partition, context, rx)?)
			}
			#[cfg(feature = "column")]
			ScanLayout::Column if node.partition.is_some() => Box::new(UnsupportedColumnScanNode::new(format!(
				"a partition scan of table '{}'",
				node.source.fully_qualified_name()
			))),
			#[cfg(feature = "column")]
			ScanLayout::Column => Box::new(ColumnTableScanNode::new(node.source.clone(), context)?),
			#[cfg(not(feature = "column"))]
			ScanLayout::Column => unreachable!("column scan layout requires the engine column feature"),
		},
		RqlQueryPlan::ViewScan(node) if node.source.def().storage_kind() == ViewStorageKind::RingBuffer => {
			Box::new(RingBufferScan::for_view(node.source.clone(), node.partition, context, rx)?)
		}
		RqlQueryPlan::ViewScan(node) => {
			Box::new(ViewScanNode::new(node.source.clone(), node.partition, context, rx)?)
		}
		RqlQueryPlan::RingBufferScan(node) => {
			Box::new(RingBufferScan::new(node.source.clone(), node.partition, context, rx)?)
		}
		RqlQueryPlan::QueueScan(node) => Box::new(QueueScan::new(node.source.clone(), context, rx)?),
		RqlQueryPlan::DictionaryScan(node) => Box::new(DictionaryScanNode::new(node.source.clone(), context)?),
		RqlQueryPlan::SeriesScan(node) => match rx.layout() {
			ScanLayout::Row => Box::new(VolcanoSeriesScanNode::new(
				node.source.clone(),
				node.key_range_start,
				node.key_range_end,
				node.variant_tag,
				node.partition,
				context,
			)?),
			#[cfg(feature = "column")]
			ScanLayout::Column => Box::new(ColumnSeriesScanNode::new(
				node.source.clone(),
				node.key_range_start,
				node.key_range_end,
				node.variant_tag,
				node.partition,
				context,
			)?),
			#[cfg(not(feature = "column"))]
			ScanLayout::Column => unreachable!("column scan layout requires the engine column feature"),
		},
		RqlQueryPlan::IndexScan(node) => {
			let table = node.source.def().clone();
			let Some(pk) = table.primary_key.clone() else {
				unimplemented!()
			};
			Box::new(IndexScanNode::new(table, IndexId::primary(pk.id), context)?)
		}
		RqlQueryPlan::RemoteScan(_) if let Mode::Type(typing) = mode => {
			return Err(typing.refuse("a remote source"));
		}
		RqlQueryPlan::RemoteScan(node) => Box::new(RemoteFetchNode::new(
			node.address,
			node.token,
			node.remote_rql,
			node.variables,
			&context,
		)?),
		RqlQueryPlan::TableVirtualScan(node) => vtable::compile_virtual_scan(node, context, rx, mode)?,

		RqlQueryPlan::RowPointLookup(RqlRowPointLookupNode {
			source,
			row_number,
		}) => Box::new(RowPointLookupNode::new(source, row_number, context, rx)?),
		RqlQueryPlan::RowListLookup(RqlRowListLookupNode {
			source,
			row_numbers,
		}) => Box::new(RowListLookupNode::new(source, row_numbers, context, rx)?),
		RqlQueryPlan::RowRangeScan(RqlRowRangeScanNode {
			source,
			start,
			end,
		}) => Box::new(RowRangeScanNode::new(source, start, end, context, rx)?),

		RqlQueryPlan::PartitionParameterScan(RqlPartitionParameterScanNode {
			keys,
			scan,
		}) => {
			let source = extract_source_name_from_query(&scan)
				.map_or_else(String::new, |name| name.text().to_string());
			let chosen = choose_partitions(&keys, &context.services.catalog, rx, &context.symbols)
				.and_then(|many| match many {
					Some(chosen) => Ok(chosen),
					None => {
						choose_partition(&keys, &context.services.catalog, rx, &context.symbols)
					}
				})
				.unwrap_or_else(|e| panic!("partition key lookup failed for '{source}': {e}"));
			match (*scan, chosen) {
				(RqlQueryPlan::TableScan(node), ScanPartitions::Many(partitions)) => Box::new(
					TableScanNode::with_partitions(node.source.clone(), partitions, context, rx)?,
				),
				(RqlQueryPlan::TableScan(node), ScanPartitions::One(partition)) => compile_in(
					RqlQueryPlan::TableScan(RqlTableScanNode {
						partition: Some(partition),
						..node
					}),
					rx,
					context,
					mode,
				)?,
				(RqlQueryPlan::ViewScan(node), ScanPartitions::One(partition)) => compile_in(
					RqlQueryPlan::ViewScan(RqlViewScanNode {
						partition: Some(partition),
						..node
					}),
					rx,
					context,
					mode,
				)?,
				(RqlQueryPlan::RingBufferScan(node), ScanPartitions::One(partition)) => compile_in(
					RqlQueryPlan::RingBufferScan(RqlRingBufferScanNode {
						partition: Some(partition),
						..node
					}),
					rx,
					context,
					mode,
				)?,
				(RqlQueryPlan::RingBufferScan(node), ScanPartitions::Nothing) => Box::new(
					RingBufferScan::new(node.source.clone(), None, context, rx)?.exhausted(),
				),
				(RqlQueryPlan::TableScan(node), ScanPartitions::Nothing) => Box::new(
					TableScanNode::new(node.source.clone(), None, context, rx)?.exhausted(),
				),
				(RqlQueryPlan::ViewScan(node), ScanPartitions::Nothing)
					if node.source.def().storage_kind() == ViewStorageKind::RingBuffer =>
				{
					Box::new(
						RingBufferScan::for_view(node.source.clone(), None, context, rx)?
							.exhausted(),
					)
				}
				(RqlQueryPlan::ViewScan(node), ScanPartitions::Nothing) => {
					Box::new(ViewScanNode::new(node.source.clone(), None, context, rx)?.exhausted())
				}
				(scan, _) => compile_in(scan, rx, context, mode)?,
			}
		}
		RqlQueryPlan::SeriesParameterScan(RqlSeriesParameterScanNode {
			starts,
			ends,
			partition_keys,
			scan,
		}) => {
			let scan = match *scan {
				RqlQueryPlan::SeriesScan(node) => match choose_series_range(
					&starts,
					&ends,
					partition_keys.as_deref(),
					&node.source.def().key,
					&context.services.catalog,
					rx,
					&context.symbols,
				)
				.unwrap_or_else(|e| {
					panic!("partition key lookup failed for '{}': {e}", node.source.def().name)
				}) {
					Some(range) if range.nothing => {
						return Ok(Box::new(
							VolcanoSeriesScanNode::new(
								node.source.clone(),
								node.key_range_start,
								node.key_range_end,
								node.variant_tag,
								None,
								context,
							)?
							.exhausted(),
						));
					}
					Some(range) => RqlQueryPlan::SeriesScan(RqlSeriesScanNode {
						key_range_start: node.key_range_start.max(range.start),
						key_range_end: match (node.key_range_end, range.end) {
							(Some(planned), Some(end)) => Some(planned.min(end)),
							(planned, end) => planned.or(end),
						},
						partition: range.partition.or(node.partition),
						..node
					}),
					None => RqlQueryPlan::SeriesScan(node),
				},
				other => other,
			};
			compile_in(scan, rx, context, mode)?
		}
		RqlQueryPlan::RowParameterLookup(RqlRowParameterLookupNode {
			source,
			predicate,
			fallback,
		}) => match choose_row_lookup(&predicate, rx.layout(), &context.symbols) {
			Some(RowPredicate::Point(row_number)) => {
				Box::new(RowPointLookupNode::new(source, row_number, context, rx)?)
			}
			Some(RowPredicate::List(row_numbers)) => {
				Box::new(RowListLookupNode::new(source, row_numbers, context, rx)?)
			}
			Some(RowPredicate::Range {
				start,
				end,
			}) => Box::new(RowRangeScanNode::new(source, start, end, context, rx)?),
			None => compile_in(*fallback, rx, context, mode)?,
		},

		RqlQueryPlan::InlineData(RqlInlineDataNode {
			rows,
		}) => Box::new(InlineDataNode::new(rows, context, rx)?),
		RqlQueryPlan::Generator(RqlGeneratorNode {
			name,
			expressions,
		}) => match mode {
			Mode::Run => Box::new(GeneratorNode::new(name, expressions, &context, rx)?),
			Mode::Type(typing) => Box::new(GeneratorNode::typed(name, expressions, &context, typing)?),
		},
		RqlQueryPlan::Variable(node) => Box::new(VariableNode::new(node.variable_expr, &context)?),
		RqlQueryPlan::Environment(_) => Box::new(EnvironmentNode::new()?),
		RqlQueryPlan::Apply(node) => {
			let Some(transform) = context.services.transforms.get_transform(node.operator.text()) else {
				return Ok(Box::new(UnknownTransformNode::new(node.operator)));
			};
			let input = node.input.expect("Apply requires input");
			let input_node = compile_in(*input, rx, context.clone(), mode)?;
			Box::new(ApplyTransformNode::new(input_node, transform, context)?)
		}
		RqlQueryPlan::RunTests(_) if let Mode::Type(typing) = mode => return Err(typing.refuse("run tests")),
		RqlQueryPlan::RunTests(node) => Box::new(RunTestsQueryNode::new(node, &context, rx)?),
		RqlQueryPlan::CallFunction(node) => match mode {
			Mode::Run => Box::new(GeneratorNode::new(node.name, node.arguments, &context, rx)?),
			Mode::Type(typing) => {
				Box::new(GeneratorNode::typed(node.name, node.arguments, &context, typing)?)
			}
		},
		RqlQueryPlan::SharedInput => unimplemented!("shared input only exists in flow compilation"),

		RqlQueryPlan::Window(node) => Box::new(UnsupportedWindowNode::new(node.fragment)),
		RqlQueryPlan::Changes(node) => Box::new(UnsupportedChangesNode::new(node.fragment)),
		RqlQueryPlan::Append(node) => Box::new(UnsupportedAppendNode::new(node.fragment)),
	})
}
