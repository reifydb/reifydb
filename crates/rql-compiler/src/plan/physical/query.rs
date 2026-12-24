// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::{catalog::view::ViewStorageKind, resolved::object::ResolvedObject};
use reifydb_rql_expression::{Expression, variables::extract_variable_names};
use reifydb_rql_plan::nodes::{
	GeneratorNode, RingBufferScanNode, RowListLookupNode, RowPointLookupNode, RowRangeScanNode, SeriesBound,
	SeriesScanNode, TableScanNode, ViewScanNode,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::{
	logical,
	logical::{
		column_bound::extract_column_bounds,
		partition_predicate::{extract_partition, range::scan_partition_keys},
		row_predicate::{RowPredicate, extract_row_key_predicate, extract_row_predicate},
		series_predicate::{extract_series_bounds, extract_series_predicate},
		tree::QueryTree,
	},
	physical::{
		AggregateNode, AssertBlockNode, AssertNode, Compiler, FilterNode, GateNode, PartitionParameterScanNode,
		PhysicalPlan, RowParameterLookupNode, SeriesParameterScanNode,
		remote::{PushDown, try_remote_push_down},
	},
};

impl Compiler {
	#[inline(never)]
	pub(crate) fn compile_aggregate(
		&mut self,
		rx: &mut Transaction<'_>,
		aggregate: logical::AggregateNode,
		input: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		let mut vars = Vec::new();
		for expr in aggregate.by.iter().chain(aggregate.map.iter()) {
			vars.extend(extract_variable_names(expr));
		}
		let input = match try_remote_push_down(input, || aggregate.ast(), vars)? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(input) => input,
		};

		return Ok(PhysicalPlan::Aggregate(AggregateNode {
			by: aggregate.by,
			map: aggregate.map,
			with: aggregate.with,
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_assert(
		&mut self,
		rx: &mut Transaction<'_>,
		assert_node: logical::AssertNode,
		input: Option<Box<QueryTree>>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = input.map(|i| self.compile_tree(rx, *i)).transpose()?;
		let input = input.map(|p| Box::new(p));

		let input = match input {
			Some(boxed_input) => {
				let vars = extract_variable_names(&assert_node.condition);
				match try_remote_push_down(*boxed_input, || assert_node.ast(), vars)? {
					PushDown::Pushed(pushed) => return Ok(pushed),
					PushDown::Local(input) => Some(Box::new(input)),
				}
			}
			None => None,
		};

		return Ok(PhysicalPlan::Assert(AssertNode {
			conditions: vec![assert_node.condition],
			message: assert_node.message,
			input,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_assert_block(
		&mut self,
		node: logical::AssertBlockNode,
	) -> Result<PhysicalPlan, ValueError> {
		return Ok(PhysicalPlan::AssertBlock(AssertBlockNode {
			rql: node.rql,
			expect_error: node.expect_error,
			message: node.message,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_filter(
		&mut self,
		rx: &mut Transaction<'_>,
		filter: logical::FilterNode,
		input: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		let vars = extract_variable_names(&filter.condition);
		let input = match try_remote_push_down(input, || filter.ast(), vars)? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(input) => input,
		};

		let row_predicate = extract_row_predicate(&filter.condition);
		let row_key_predicate = match row_predicate {
			Some(_) => None,
			None => extract_row_key_predicate(&filter.condition),
		};
		if row_predicate.is_some() || row_key_predicate.is_some() {
			let source = match &input {
				PhysicalPlan::TableScan(scan) if scan.source.def().partition_by.is_empty() => {
					Some(ResolvedObject::Table(scan.source.clone()))
				}
				PhysicalPlan::ViewScan(scan)
					if scan.source.def().sort().is_empty()
						&& scan.source.def().partition_by().is_empty()
						&& scan.source.def().storage_kind() != ViewStorageKind::Series =>
				{
					Some(ResolvedObject::View(scan.source.clone()))
				}
				PhysicalPlan::RingBufferScan(scan) if scan.source.def().partition_by.is_empty() => {
					Some(ResolvedObject::RingBuffer(scan.source.clone()))
				}
				_ => None,
			};

			if let Some(source) = source {
				if let Some(predicate) = row_key_predicate {
					let fallback = PhysicalPlan::Filter(FilterNode {
						conditions: vec![filter.condition],
						input: Box::new(input),
					});
					return Ok(PhysicalPlan::RowParameterLookup(RowParameterLookupNode {
						source,
						predicate,
						fallback: Box::new(fallback),
					}));
				}

				if let Some(predicate) = row_predicate {
					match predicate {
						RowPredicate::Point(row_number) => {
							return Ok(PhysicalPlan::RowPointLookup(RowPointLookupNode {
								source,
								row_number,
							}));
						}
						RowPredicate::List(row_numbers) => {
							return Ok(PhysicalPlan::RowListLookup(RowListLookupNode {
								source,
								row_numbers,
							}));
						}
						RowPredicate::Range {
							start,
							end,
						} => {
							return Ok(PhysicalPlan::RowRangeScan(RowRangeScanNode {
								source,
								start,
								end,
							}));
						}
					}
				}
			}
		}

		let input = bound_series_scan(input, &filter.condition);
		if let PhysicalPlan::SeriesScan(ref scan) = input {
			let def = scan.source.def();
			let partitioned = !def.partition_by.is_empty();
			let partition = if partitioned {
				extract_partition(&filter.condition, &def.columns, &def.partition_by)
			} else {
				None
			};

			if partitioned
				&& partition.is_none() && let Some(partition_keys) =
				scan_partition_keys(&filter.condition, &def.columns, &def.partition_by)?
			{
				let (starts, ends) = if def.tag.is_none() {
					extract_series_bounds(&filter.condition, def.key.column())
				} else {
					(Vec::new(), Vec::new())
				};
				let deferred = PhysicalPlan::SeriesParameterScan(SeriesParameterScanNode {
					starts,
					ends,
					partition_keys: Some(partition_keys),
					scan: Box::new(input),
				});
				return Ok(PhysicalPlan::Filter(FilterNode {
					conditions: vec![filter.condition],
					input: Box::new(deferred),
				}));
			}

			let pushable = if partitioned && partition.is_none() {
				None
			} else {
				extract_series_predicate(&filter.condition, def.key.column()).filter(|sp| {
					def.tag.is_none()
						|| sp.variant_tag.is_some() || (sp.key_start.is_none() && sp.key_end.is_none())
				})
			};

			let ranged = !(partitioned && partition.is_none())
				&& (def.tag.is_none() || pushable.as_ref().is_some_and(|sp| sp.variant_tag.is_some()));
			let (starts, ends) = if ranged {
				let (starts, ends) = extract_series_bounds(&filter.condition, def.key.column());
				let variable = |bound: &SeriesBound| matches!(bound, SeriesBound::Variable(_));
				(
					starts.into_iter().filter(variable).collect::<Vec<_>>(),
					ends.into_iter().filter(variable).collect::<Vec<_>>(),
				)
			} else {
				(Vec::new(), Vec::new())
			};
			let deferred = !starts.is_empty() || !ends.is_empty();

			if pushable.is_some() || partition.is_some() || deferred {
				let rewritten = if pushable.is_some() || partition.is_some() {
					PhysicalPlan::SeriesScan(SeriesScanNode {
						source: scan.source.clone(),
						key_range_start: pushable
							.as_ref()
							.and_then(|sp| sp.key_start)
							.or(scan.key_range_start),
						key_range_end: pushable
							.as_ref()
							.and_then(|sp| sp.key_end)
							.or(scan.key_range_end),
						variant_tag: pushable
							.as_ref()
							.and_then(|sp| sp.variant_tag)
							.or(scan.variant_tag),
						partition: partition.or(scan.partition.clone()),
						column_bounds: scan.column_bounds.clone(),
					})
				} else {
					input
				};
				let rewritten = if deferred {
					PhysicalPlan::SeriesParameterScan(SeriesParameterScanNode {
						starts,
						ends,
						partition_keys: None,
						scan: Box::new(rewritten),
					})
				} else {
					rewritten
				};
				let remaining = match pushable {
					Some(sp) => sp.remaining,
					None => vec![filter.condition],
				};
				if remaining.is_empty() {
					return Ok(rewritten);
				} else {
					return Ok(PhysicalPlan::Filter(FilterNode {
						conditions: remaining,
						input: Box::new(rewritten),
					}));
				}
			}
		}

		if let PhysicalPlan::TableScan(ref scan) = input {
			let def = scan.source.def();
			if !def.partition_by.is_empty()
				&& let Some(partition) =
					extract_partition(&filter.condition, &def.columns, &def.partition_by)
			{
				let pruned = PhysicalPlan::TableScan(TableScanNode {
					source: scan.source.clone(),
					partition: Some(partition),
				});
				return Ok(PhysicalPlan::Filter(FilterNode {
					conditions: vec![filter.condition],
					input: Box::new(pruned),
				}));
			}
			if !def.partition_by.is_empty()
				&& let Some(keys) =
					scan_partition_keys(&filter.condition, &def.columns, &def.partition_by)?
			{
				let pruned = PhysicalPlan::PartitionParameterScan(PartitionParameterScanNode {
					keys,
					scan: Box::new(input),
				});
				return Ok(PhysicalPlan::Filter(FilterNode {
					conditions: vec![filter.condition],
					input: Box::new(pruned),
				}));
			}
		}

		if let PhysicalPlan::RingBufferScan(ref scan) = input {
			let def = scan.source.def();
			if !def.partition_by.is_empty()
				&& let Some(partition) =
					extract_partition(&filter.condition, &def.columns, &def.partition_by)
			{
				let pruned = PhysicalPlan::RingBufferScan(RingBufferScanNode {
					source: scan.source.clone(),
					partition: Some(partition),
				});
				return Ok(PhysicalPlan::Filter(FilterNode {
					conditions: vec![filter.condition],
					input: Box::new(pruned),
				}));
			}
			if !def.partition_by.is_empty()
				&& let Some(keys) =
					scan_partition_keys(&filter.condition, &def.columns, &def.partition_by)?
			{
				let pruned = PhysicalPlan::PartitionParameterScan(PartitionParameterScanNode {
					keys,
					scan: Box::new(input),
				});
				return Ok(PhysicalPlan::Filter(FilterNode {
					conditions: vec![filter.condition],
					input: Box::new(pruned),
				}));
			}
		}

		if let PhysicalPlan::ViewScan(ref scan) = input {
			let def = scan.source.def();
			if !def.partition_by().is_empty()
				&& let Some(partition) =
					extract_partition(&filter.condition, def.columns(), def.partition_by())
			{
				let pruned = PhysicalPlan::ViewScan(ViewScanNode {
					source: scan.source.clone(),
					partition: Some(partition),
				});
				return Ok(PhysicalPlan::Filter(FilterNode {
					conditions: vec![filter.condition],
					input: Box::new(pruned),
				}));
			}
			if !def.partition_by().is_empty()
				&& let Some(keys) =
					scan_partition_keys(&filter.condition, def.columns(), def.partition_by())?
			{
				let pruned = PhysicalPlan::PartitionParameterScan(PartitionParameterScanNode {
					keys,
					scan: Box::new(input),
				});
				return Ok(PhysicalPlan::Filter(FilterNode {
					conditions: vec![filter.condition],
					input: Box::new(pruned),
				}));
			}
		}

		return Ok(PhysicalPlan::Filter(FilterNode {
			conditions: vec![filter.condition],
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_gate(
		&mut self,
		rx: &mut Transaction<'_>,
		gate: logical::GateNode,
		input: Box<QueryTree>,
	) -> Result<PhysicalPlan, ValueError> {
		let input = self.compile_tree(rx, *input)?;

		let vars = extract_variable_names(&gate.condition);
		let input = match try_remote_push_down(input, || gate.ast(), vars)? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(input) => input,
		};

		return Ok(PhysicalPlan::Gate(GateNode {
			conditions: vec![gate.condition],
			input: Box::new(input),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_generator(
		&mut self,
		generator: logical::GeneratorNode,
	) -> Result<PhysicalPlan, ValueError> {
		return Ok(PhysicalPlan::Generator(GeneratorNode {
			name: generator.name.to_owned(),
			expressions: generator.expressions,
		}));
	}
}

fn bound_series_scan(input: PhysicalPlan, condition: &Expression) -> PhysicalPlan {
	match input {
		PhysicalPlan::SeriesScan(mut scan) => {
			let bounds = extract_column_bounds(condition, &scan.source.def().columns);
			scan.column_bounds.extend(bounds);
			PhysicalPlan::SeriesScan(scan)
		}
		other => other,
	}
}
