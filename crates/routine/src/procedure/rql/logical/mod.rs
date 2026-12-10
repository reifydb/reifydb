// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod describe;

use std::sync::LazyLock;

use bumpalo::Bump;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_rql::plan::logical::{
	AppendNode, JoinInnerNode, JoinLeftNode, JoinNaturalNode, LogicalPlan, LookupNode, compile_logical,
};
use reifydb_rql_frontend::ast::parse_str;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::procedure::{
	named_columns, overlay_row,
	rql::{extract_query, logical::describe::describe},
};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("rql::logical"));

pub struct RqlLogical;

impl Default for RqlLogical {
	fn default() -> Self {
		Self::new()
	}
}

impl RqlLogical {
	pub fn new() -> Self {
		Self
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for RqlLogical {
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
		let query = extract_query(ctx.params, "rql::logical")?;

		let bump = Bump::new();
		let statements = parse_str(&bump, query.as_str())?;

		let mut walker = LogicalWalker::default();
		for statement in statements {
			let plans = compile_logical(&bump, ctx.catalog, ctx.tx, statement)?;
			for plan in plans.iter() {
				walker.walk(plan, 0, None);
			}
		}

		Ok(walker.into_output())
	}
}

impl Procedure for RqlLogical {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(logical_columns())
	}
}

fn logical_columns() -> Vec<(String, TypeSpec)> {
	named_columns(&[
		("idx", TypeSpec::bare(ValueType::Int32)),
		("depth", TypeSpec::bare(ValueType::Int32)),
		("parent", TypeSpec::optional(ValueType::Int32)),
		("kind", TypeSpec::bare(ValueType::Utf8)),
		("detail", TypeSpec::bare(ValueType::Utf8)),
	])
}

#[derive(Default)]
struct LogicalWalker {
	idx: Vec<i32>,
	depth: Vec<i32>,
	parent: Vec<Option<i32>>,
	kind: Vec<String>,
	detail: Vec<String>,
}

impl LogicalWalker {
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
			columns: logical_columns(),
			rows,
		}
	}

	fn walk(&mut self, plan: &LogicalPlan<'_>, depth: i32, parent: Option<i32>) {
		let (kind, detail) = describe(plan);
		let me = self.emit(depth, parent, kind, detail);
		self.recurse_children(plan, depth + 1, Some(me));
	}

	fn recurse_children(&mut self, plan: &LogicalPlan<'_>, depth: i32, parent: Option<i32>) {
		match plan {
			LogicalPlan::Pipeline(pipeline) => {
				for step in pipeline.steps.iter() {
					self.walk(step, depth, parent);
				}
			}
			LogicalPlan::JoinInner(JoinInnerNode {
				subquery,
				..
			})
			| LogicalPlan::JoinLeft(JoinLeftNode {
				subquery,
				..
			})
			| LogicalPlan::JoinNatural(JoinNaturalNode {
				subquery,
				..
			})
			| LogicalPlan::Lookup(LookupNode {
				subquery,
				..
			}) => {
				for child in subquery.iter() {
					self.walk(child, depth, parent);
				}
			}
			LogicalPlan::Append(AppendNode::Query {
				with,
				..
			}) => {
				for child in with.iter() {
					self.walk(child, depth, parent);
				}
			}
			LogicalPlan::DeleteTable(node) => {
				if let Some(input) = &node.input {
					self.walk(input, depth, parent);
				}
			}
			LogicalPlan::DeleteRingBuffer(node) => {
				if let Some(input) = &node.input {
					self.walk(input, depth, parent);
				}
			}
			LogicalPlan::Update(node) => {
				if let Some(input) = &node.input {
					self.walk(input, depth, parent);
				}
			}
			LogicalPlan::UpdateRingBuffer(node) => {
				if let Some(input) = &node.input {
					self.walk(input, depth, parent);
				}
			}
			LogicalPlan::UpdateSeries(node) => {
				if let Some(input) = &node.input {
					self.walk(input, depth, parent);
				}
			}
			LogicalPlan::Conditional(node) => {
				let branches = [&node.then_branch]
					.into_iter()
					.chain(node.else_ifs.iter().map(|else_if| &else_if.then_branch))
					.chain(node.else_branch.iter());
				for branch in branches {
					for stmt in branch.iter() {
						for child in stmt.iter() {
							self.walk(child, depth, parent);
						}
					}
				}
			}
			LogicalPlan::DefineFunction(def) => {
				for stmt in def.body.iter() {
					for child in stmt.iter() {
						self.walk(child, depth, parent);
					}
				}
			}
			LogicalPlan::DefineClosure(def) => {
				for stmt in def.body.iter() {
					for child in stmt.iter() {
						self.walk(child, depth, parent);
					}
				}
			}
			_ => {}
		}
	}
}
