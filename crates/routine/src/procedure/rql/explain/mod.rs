// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod describe;
mod series_scan;

use std::sync::{Arc, LazyLock};

use reifydb_policy::inject_from_policies;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_rql_compiler::{
	optimize::optimize_physical,
	plan::{
		logical::{PlanTarget, compile_logical},
		physical::{
			AggregateNode, AppendPhysicalNode, ApplyNode, AssertNode, DistinctNode, ExtendNode, FilterNode,
			GateNode, JoinInnerNode, JoinLeftNode, JoinNaturalNode, LookupNode, MapNode,
			PartitionParameterScanNode, PatchNode, PhysicalPlan, SeriesParameterScanNode, SortNode,
			TakeNode, compile_physical,
		},
		system_columns::check_system_columns,
	},
};
use reifydb_rql_syntax::ast::parse;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::procedure::{
	named_columns, overlay_row,
	rql::{explain::describe::describe, extract_query},
};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("rql::explain"));

pub struct RqlExplain;

impl Default for RqlExplain {
	fn default() -> Self {
		Self::new()
	}
}

impl RqlExplain {
	pub fn new() -> Self {
		Self
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for RqlExplain {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn attaches_row_metadata(&self) -> bool {
		false
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let query = extract_query(ctx.params, "rql::explain")?;

		let source: Arc<str> = Arc::from(query.as_str());
		let statements = parse(&source)?;

		let mut walker = PhysicalWalker::default();
		for statement in statements {
			let logical = compile_logical(ctx.catalog, ctx.tx, statement, PlanTarget::OneShot)?;
			let logical = inject_from_policies(logical, ctx.catalog, ctx.tx)?;
			if let Some(mut plan) = compile_physical(ctx.catalog, ctx.tx, logical)? {
				optimize_physical(&mut plan);
				check_system_columns(&mut plan)?;
				walker.walk(&plan, 0, None);
			}
		}

		Ok(walker.into_output())
	}
}

impl Procedure for RqlExplain {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(explain_columns())
	}
}

fn explain_columns() -> Vec<(String, TypeSpec)> {
	named_columns(&[
		("idx", TypeSpec::bare(ValueType::Int32)),
		("depth", TypeSpec::bare(ValueType::Int32)),
		("parent", TypeSpec::optional(ValueType::Int32)),
		("kind", TypeSpec::bare(ValueType::Utf8)),
		("detail", TypeSpec::bare(ValueType::Utf8)),
	])
}

#[derive(Default)]
struct PhysicalWalker {
	idx: Vec<i32>,
	depth: Vec<i32>,
	parent: Vec<Option<i32>>,
	kind: Vec<String>,
	detail: Vec<String>,
}

impl PhysicalWalker {
	fn emit(&mut self, depth: i32, parent: Option<i32>, kind: &str, detail: String) -> i32 {
		let next = self.idx.len() as i32;
		self.idx.push(next);
		self.depth.push(depth);
		self.parent.push(parent);
		self.kind.push(kind.to_string());
		self.detail.push(detail);
		next
	}

	fn into_output(self) -> ProcedureOutput {
		let rows =
			self.idx.into_iter()
				.zip(self.depth)
				.zip(self.parent)
				.zip(self.kind)
				.zip(self.detail)
				.map(|((((idx, depth), parent), kind), detail)| {
					overlay_row([
						Value::Int32(idx),
						Value::Int32(depth),
						parent.map_or(Value::none_of(ValueType::Int32), Value::Int32),
						Value::Utf8(kind),
						Value::Utf8(detail),
					])
				})
				.collect();
		ProcedureOutput {
			columns: explain_columns(),
			rows,
		}
	}

	fn walk(&mut self, plan: &PhysicalPlan, depth: i32, parent: Option<i32>) {
		let (kind, detail) = describe(plan);
		let me = self.emit(depth, parent, kind, detail);
		self.recurse_children(plan, depth + 1, Some(me));
	}

	fn recurse_children(&mut self, plan: &PhysicalPlan, depth: i32, parent: Option<i32>) {
		match plan {
			PhysicalPlan::Aggregate(AggregateNode {
				input,
				..
			}) => self.walk(input, depth, parent),
			PhysicalPlan::Filter(FilterNode {
				input,
				..
			}) => self.walk(input, depth, parent),
			PhysicalPlan::RowPointLookup(node) => {
				if node.has_variable_key() {
					self.walk(&node.fallback, depth, parent)
				}
			}
			PhysicalPlan::PendingAccess(node) => self.walk(&node.chosen, depth, parent),
			PhysicalPlan::RowRangeScan(node) => {
				if node.has_variable_key() {
					self.walk(&node.fallback, depth, parent)
				}
			}
			PhysicalPlan::PartitionParameterScan(PartitionParameterScanNode {
				scan,
				..
			}) => self.walk(scan, depth, parent),
			PhysicalPlan::SeriesParameterScan(SeriesParameterScanNode {
				scan,
				..
			}) => self.walk(scan, depth, parent),
			PhysicalPlan::Gate(GateNode {
				input,
				..
			}) => self.walk(input, depth, parent),
			PhysicalPlan::Assert(AssertNode {
				input: Some(input),
				..
			}) => {
				self.walk(input, depth, parent);
			}
			PhysicalPlan::Take(TakeNode {
				input,
				..
			}) => self.walk(input, depth, parent),
			PhysicalPlan::Sort(SortNode {
				input,
				..
			}) => self.walk(input, depth, parent),
			PhysicalPlan::Map(MapNode {
				input: Some(input),
				..
			}) => {
				self.walk(input, depth, parent);
			}
			PhysicalPlan::Extend(ExtendNode {
				input: Some(input),
				..
			}) => {
				self.walk(input, depth, parent);
			}
			PhysicalPlan::Patch(PatchNode {
				input: Some(input),
				..
			}) => {
				self.walk(input, depth, parent);
			}
			PhysicalPlan::JoinInner(JoinInnerNode {
				left,
				right,
				..
			}) => {
				self.walk(left, depth, parent);
				self.walk(right, depth, parent);
			}
			PhysicalPlan::JoinLeft(JoinLeftNode {
				left,
				right,
				..
			}) => {
				self.walk(left, depth, parent);
				self.walk(right, depth, parent);
			}
			PhysicalPlan::JoinNatural(JoinNaturalNode {
				left,
				right,
				..
			}) => {
				self.walk(left, depth, parent);
				self.walk(right, depth, parent);
			}
			PhysicalPlan::Lookup(LookupNode {
				left,
				right,
				..
			}) => {
				self.walk(left, depth, parent);
				self.walk(right, depth, parent);
			}
			PhysicalPlan::Apply(ApplyNode {
				input: Some(input),
				..
			}) => {
				self.walk(input, depth, parent);
			}
			PhysicalPlan::Distinct(DistinctNode {
				input,
				..
			}) => self.walk(input, depth, parent),
			PhysicalPlan::Changes(node) => self.walk(&node.input, depth, parent),
			PhysicalPlan::Window(node) => {
				if let Some(input) = &node.input {
					self.walk(input, depth, parent);
				}
			}
			PhysicalPlan::Conditional(node) => {
				for child in node.then_branch.iter() {
					self.walk(child, depth, parent);
				}
				for else_if in node.else_ifs.iter() {
					for child in else_if.then_branch.iter() {
						self.walk(child, depth, parent);
					}
				}
				for child in node.else_branch.iter().flatten() {
					self.walk(child, depth, parent);
				}
			}
			PhysicalPlan::DefineFunction(def) => {
				for child in def.body.iter() {
					self.walk(child, depth, parent);
				}
			}
			PhysicalPlan::Append(AppendPhysicalNode::Query {
				left,
				right,
				..
			}) => {
				self.walk(left, depth, parent);
				self.walk(right, depth, parent);
			}
			_ => {}
		}
	}
}
