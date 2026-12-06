// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod describe;

use std::sync::LazyLock;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use bumpalo::Bump;
use reifydb_core::value::{batch::batch, column::factory};
use reifydb_routine_abi::{Routine, RoutineInfo, context::ProcedureContext, error::RoutineError};
use reifydb_rql::{
	optimize::optimize_physical,
	plan::{
		logical::compile_logical,
		physical::{
			AggregateNode, AppendPhysicalNode, ApplyNode, AssertNode, DistinctNode, ExtendNode, FilterNode,
			GateNode, JoinInnerNode, JoinLeftNode, JoinNaturalNode, LookupNode, MapNode,
			PartitionParameterScanNode, PatchNode, PhysicalPlan, RowParameterLookupNode,
			SeriesParameterScanNode, SortNode, TakeNode, compile_physical,
		},
		system_columns::check_system_columns,
	},
};
use reifydb_rql_frontend::ast::parse_str;
use reifydb_value::value::value_type::ValueType;

use crate::procedure::rql::{explain::describe::describe, extract_query};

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
		_args: &[(FieldRef, ArrayRef)],
	) -> Result<RecordBatch, RoutineError> {
		let query = extract_query(ctx.params, "rql::explain")?;

		let bump = Bump::new();
		let statements = parse_str(&bump, query.as_str())?;

		let mut walker = PhysicalWalker::default();
		for statement in statements {
			let logical = compile_logical(&bump, ctx.catalog, ctx.tx, statement)?;
			if let Some(mut plan) = compile_physical(&bump, ctx.catalog, ctx.routines, ctx.tx, logical)? {
				optimize_physical(&mut plan);
				check_system_columns(&plan)?;
				walker.walk(&plan, 0, None);
			}
		}

		walker.into_columns()
	}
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

	fn into_columns(self) -> Result<RecordBatch, RoutineError> {
		Ok(batch(vec![
			factory::int32("idx", self.idx),
			factory::int32("depth", self.depth),
			factory::int32_optional("parent", self.parent),
			factory::utf8("kind", self.kind),
			factory::utf8("detail", self.detail),
		])?)
	}

	fn walk(&mut self, plan: &PhysicalPlan<'_>, depth: i32, parent: Option<i32>) {
		let (kind, detail) = describe(plan);
		let me = self.emit(depth, parent, kind, detail);
		self.recurse_children(plan, depth + 1, Some(me));
	}

	fn recurse_children(&mut self, plan: &PhysicalPlan<'_>, depth: i32, parent: Option<i32>) {
		match plan {
			PhysicalPlan::Aggregate(AggregateNode {
				input,
				..
			}) => self.walk(input, depth, parent),
			PhysicalPlan::Filter(FilterNode {
				input,
				..
			}) => self.walk(input, depth, parent),
			PhysicalPlan::RowParameterLookup(RowParameterLookupNode {
				fallback,
				..
			}) => self.walk(fallback, depth, parent),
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
