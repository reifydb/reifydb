// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{Expression, variables::extract_variable_names};
use reifydb_rql_plan::{
	logical,
	nodes::{GeneratorNode, access::ScanSource},
	physical::{AggregateNode, AssertBlockNode, AssertNode, FilterNode, GateNode, PendingAccessNode, PhysicalPlan},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::{
	access::{SeriesAccess, access_plan, choose_access, narrow_series, series_plan, series_scan},
	logical::{
		query::{aggregate::aggregate_ast, assert::assert_ast, filter::filter_ast, gate::gate_ast},
		tree::QueryTree,
	},
	physical::{
		Compiler,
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
		let input = match try_remote_push_down(input, || aggregate_ast(&aggregate), vars)? {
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
				match try_remote_push_down(*boxed_input, || assert_ast(&assert_node), vars)? {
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
		let input = match try_remote_push_down(input, || filter_ast(&filter), vars)? {
			PushDown::Pushed(pushed) => return Ok(pushed),
			PushDown::Local(input) => input,
		};

		let condition = filter.condition;
		match input {
			PhysicalPlan::PendingAccess(pending) => match *pending.chosen {
				PhysicalPlan::SeriesScan(chosen) => {
					let mut conditions = pending.conditions;
					let access = narrow_series(
						&chosen.source,
						SeriesAccess::of(&chosen),
						&condition.clone().keep_literals(),
					)?;
					conditions.push(condition);
					Ok(PhysicalPlan::PendingAccess(PendingAccessNode {
						conditions,
						scan: pending.scan,
						chosen: Box::new(series_plan(chosen.source, access)),
					}))
				}
				chosen => Ok(plain_filter(
					condition,
					PhysicalPlan::PendingAccess(PendingAccessNode {
						conditions: pending.conditions,
						scan: pending.scan,
						chosen: Box::new(chosen),
					}),
				)),
			},
			PhysicalPlan::SeriesScan(scan) if scan != series_scan(scan.source.clone()) => {
				let access = narrow_series(
					&scan.source,
					SeriesAccess::of(&scan),
					&condition.keep_literals(),
				)?;
				Ok(series_plan(scan.source, access))
			}
			PhysicalPlan::SeriesScan(scan) => filter_scan(ScanSource::Series(scan.source), condition),
			PhysicalPlan::TableScan(scan) => filter_scan(ScanSource::Table(scan.source), condition),
			PhysicalPlan::ViewScan(scan) => filter_scan(ScanSource::View(scan.source), condition),
			PhysicalPlan::RingBufferScan(scan) => {
				filter_scan(ScanSource::RingBuffer(scan.source), condition)
			}
			input => Ok(plain_filter(condition, input)),
		}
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
		let input = match try_remote_push_down(input, || gate_ast(&gate), vars)? {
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

fn plain_filter(condition: Expression, input: PhysicalPlan) -> PhysicalPlan {
	PhysicalPlan::Filter(FilterNode {
		conditions: vec![condition],
		input: Box::new(input),
	})
}

fn filter_scan(scan: ScanSource, condition: Expression) -> Result<PhysicalPlan, ValueError> {
	if !condition.has_lifted() {
		let conditions = vec![condition];
		let path = choose_access(&conditions, &scan)?;
		return Ok(access_plan(scan, path, conditions));
	}
	let kept = vec![condition.clone().keep_literals()];
	let path = choose_access(&kept, &scan)?;
	Ok(PhysicalPlan::PendingAccess(PendingAccessNode {
		conditions: vec![condition],
		scan: scan.clone(),
		chosen: Box::new(access_plan(scan, path, kept)),
	}))
}
