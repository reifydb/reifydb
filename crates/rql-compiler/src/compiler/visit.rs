// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::Arc};

use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{
	instruction::Instruction,
	nodes::{ColumnBoundValue, PartitionKey, RowKey, ScalarNode, SeriesBound, TakeLimit, mutate::InsertQueueNode},
	query::QueryPlan,
};
use reifydb_value::error::ValueError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Folding {
	Never,
	Whole,
	Projection,
}

pub(crate) trait PlanVisitor {
	fn expression(&mut self, expression: &mut Expression, folding: Folding);

	fn source(&mut self, plan: &mut QueryPlan) -> Result<(), ValueError>;

	fn literal_push(&mut self, instruction: &mut Instruction) -> Result<(), ValueError>;

	fn variable(&mut self, _name: &str) {}
}

pub(crate) fn is_shareable(instructions: &[Instruction]) -> bool {
	instructions.iter().all(|instruction| match instruction {
		Instruction::DefineFunction(function) => is_shareable(&function.body),
		Instruction::DefineClosure(closure) => is_shareable(&closure.body),
		Instruction::PushConst(_)
		| Instruction::PushNone
		| Instruction::PushLifted {
			..
		}
		| Instruction::Pop
		| Instruction::Dup
		| Instruction::LoadVar(_)
		| Instruction::StoreVar(_)
		| Instruction::DeclareVar(_)
		| Instruction::FieldAccess {
			..
		}
		| Instruction::Add
		| Instruction::Sub
		| Instruction::Mul
		| Instruction::Div
		| Instruction::Rem
		| Instruction::Negate
		| Instruction::LogicNot
		| Instruction::CmpEq
		| Instruction::CmpNe
		| Instruction::CmpLt
		| Instruction::CmpLe
		| Instruction::CmpGt
		| Instruction::CmpGe
		| Instruction::LogicAnd
		| Instruction::LogicOr
		| Instruction::LogicXor
		| Instruction::Between
		| Instruction::InList {
			..
		}
		| Instruction::MakeList {
			..
		}
		| Instruction::MakeRecord {
			..
		}
		| Instruction::Cast(_)
		| Instruction::Jump(_)
		| Instruction::JumpIfFalsePop(_)
		| Instruction::JumpIfTruePop(_)
		| Instruction::SkipRight {
			..
		}
		| Instruction::EnterScope(_)
		| Instruction::ExitScope
		| Instruction::Break {
			..
		}
		| Instruction::Continue {
			..
		}
		| Instruction::ForInit {
			..
		}
		| Instruction::ForNext {
			..
		}
		| Instruction::Call {
			..
		}
		| Instruction::ReturnValue
		| Instruction::ReturnVoid
		| Instruction::Query(_)
		| Instruction::EvalScalar(_)
		| Instruction::Dispatch(_)
		| Instruction::Delete(_)
		| Instruction::DeleteRingBuffer(_)
		| Instruction::DeleteSeries(_)
		| Instruction::InsertTable(_)
		| Instruction::InsertRingBuffer(_)
		| Instruction::InsertQueue(_)
		| Instruction::InsertDictionary(_)
		| Instruction::InsertSeries(_)
		| Instruction::Update(_)
		| Instruction::UpdateRingBuffer(_)
		| Instruction::UpdateSeries(_)
		| Instruction::Append {
			..
		}
		| Instruction::Emit {
			..
		}
		| Instruction::Nop
		| Instruction::Halt => true,
		_ => false,
	})
}

pub(crate) fn visit_instructions(
	instructions: &mut Arc<[Instruction]>,
	visitor: &mut dyn PlanVisitor,
) -> Result<(), ValueError> {
	for step in Arc::make_mut(instructions) {
		visit_instruction(step, visitor)?;
	}
	Ok(())
}

pub(crate) fn visit_instruction(
	instruction: &mut Instruction,
	visitor: &mut dyn PlanVisitor,
) -> Result<(), ValueError> {
	let (input, returning) = match instruction {
		Instruction::PushLifted {
			..
		} => return visitor.literal_push(instruction),
		Instruction::DefineFunction(function) => return visit_instructions(&mut function.body, visitor),
		Instruction::DefineClosure(closure) => return visit_instructions(&mut closure.body, visitor),
		Instruction::Query(plan) => return visit_query(plan, visitor),
		Instruction::EvalScalar(ScalarNode::Expression(alias)) => {
			visitor.expression(&mut alias.expression, Folding::Whole);
			return Ok(());
		}
		Instruction::EvalScalar(ScalarNode::Variable(node)) => {
			visitor.variable(node.variable_expr.name());
			return Ok(());
		}
		Instruction::Dispatch(node) => {
			node.fields.iter_mut().for_each(|(_, value)| visitor.expression(value, Folding::Never));
			return Ok(());
		}
		Instruction::InsertQueue(node) => {
			visit_queue_input(node, visitor)?;
			return visit_optional(&mut node.returning, visitor);
		}
		Instruction::Delete(node) => (&mut node.input, &mut node.returning),
		Instruction::DeleteRingBuffer(node) => (&mut node.input, &mut node.returning),
		Instruction::DeleteSeries(node) => (&mut node.input, &mut node.returning),
		Instruction::InsertTable(node) => (&mut node.input, &mut node.returning),
		Instruction::InsertRingBuffer(node) => (&mut node.input, &mut node.returning),
		Instruction::InsertDictionary(node) => (&mut node.input, &mut node.returning),
		Instruction::InsertSeries(node) => (&mut node.input, &mut node.returning),
		Instruction::Update(node) => (&mut node.input, &mut node.returning),
		Instruction::UpdateRingBuffer(node) => (&mut node.input, &mut node.returning),
		Instruction::UpdateSeries(node) => (&mut node.input, &mut node.returning),
		_ => return Ok(()),
	};
	visit_query(input, visitor)?;
	visit_optional(returning, visitor)
}

fn visit_queue_input(node: &mut InsertQueueNode, visitor: &mut dyn PlanVisitor) -> Result<(), ValueError> {
	match &mut *node.input {
		QueryPlan::Extend(extend) if node.has_deduplication || node.has_not_before => {
			visit_all(&mut extend.extend, Folding::Never, visitor);
			visit_optional(&mut extend.input, visitor)
		}
		input => visit_query(input, visitor),
	}
}

fn visit_optional(plan: &mut Option<Box<QueryPlan>>, visitor: &mut dyn PlanVisitor) -> Result<(), ValueError> {
	match plan {
		Some(plan) => visit_query(plan, visitor),
		None => Ok(()),
	}
}

fn visit_all(expressions: &mut [Expression], folding: Folding, visitor: &mut dyn PlanVisitor) {
	for expression in expressions {
		visitor.expression(expression, folding);
	}
}

fn visit_query(plan: &mut QueryPlan, visitor: &mut dyn PlanVisitor) -> Result<(), ValueError> {
	match plan {
		QueryPlan::PendingAccess(_) | QueryPlan::InlineData(_) | QueryPlan::RemoteScan(_) => {
			visitor.source(plan)
		}
		QueryPlan::RowPointLookup(node) => {
			node.keys.iter().for_each(|key| visit_row_key(key, visitor));
			visit_query(&mut node.fallback, visitor)
		}
		QueryPlan::RowRangeScan(node) => {
			visit_row_key(&node.start, visitor);
			visit_row_key(&node.end, visitor);
			visit_query(&mut node.fallback, visitor)
		}
		QueryPlan::PartitionParameterScan(node) => {
			node.keys.iter().for_each(|key| visit_partition_key(key, visitor));
			visit_query(&mut node.scan, visitor)
		}
		QueryPlan::SeriesScan(node) => {
			for bound in &node.column_bounds {
				if let ColumnBoundValue::Variable(variable) = &bound.value {
					visitor.variable(variable.name());
				}
			}
			Ok(())
		}
		QueryPlan::SeriesParameterScan(node) => {
			for bound in node.starts.iter().chain(&node.ends) {
				if let SeriesBound::Variable(variable) = bound {
					visitor.variable(variable.name());
				}
			}
			node.partition_keys.iter().flatten().for_each(|key| visit_partition_key(key, visitor));
			visit_query(&mut node.scan, visitor)
		}
		QueryPlan::Aggregate(node) => {
			visit_all(&mut node.by, Folding::Projection, visitor);
			visit_all(&mut node.map, Folding::Projection, visitor);
			visit_query(&mut node.input, visitor)
		}
		QueryPlan::Assert(node) => {
			visit_all(&mut node.conditions, Folding::Never, visitor);
			visit_optional(&mut node.input, visitor)
		}
		QueryPlan::Distinct(node) => visit_query(&mut node.input, visitor),
		QueryPlan::Changes(node) => visit_query(&mut node.input, visitor),
		QueryPlan::Filter(node) => {
			visit_all(&mut node.conditions, Folding::Whole, visitor);
			visit_query(&mut node.input, visitor)
		}
		QueryPlan::Gate(node) => {
			visit_all(&mut node.conditions, Folding::Whole, visitor);
			visit_query(&mut node.input, visitor)
		}
		QueryPlan::JoinInner(node) => {
			visit_all(&mut node.on, Folding::Whole, visitor);
			visit_query(&mut node.left, visitor)?;
			visit_query(&mut node.right, visitor)
		}
		QueryPlan::JoinLeft(node) => {
			visit_all(&mut node.on, Folding::Whole, visitor);
			visit_query(&mut node.left, visitor)?;
			visit_query(&mut node.right, visitor)
		}
		QueryPlan::JoinNatural(node) => {
			visit_query(&mut node.left, visitor)?;
			visit_query(&mut node.right, visitor)
		}
		QueryPlan::Lookup(node) => {
			visit_all(&mut node.on, Folding::Whole, visitor);
			visit_query(&mut node.left, visitor)?;
			visit_query(&mut node.right, visitor)
		}
		QueryPlan::Append(node) => {
			visit_query(&mut node.left, visitor)?;
			visit_query(&mut node.right, visitor)
		}
		QueryPlan::Take(node) => {
			if let TakeLimit::Variable(name) = &node.take {
				visitor.variable(name);
			}
			visit_query(&mut node.input, visitor)
		}
		QueryPlan::Variable(node) => {
			visitor.variable(node.variable_expr.name());
			Ok(())
		}
		QueryPlan::Sort(node) => visit_query(&mut node.input, visitor),
		QueryPlan::Map(node) => {
			visit_all(&mut node.map, Folding::Projection, visitor);
			visit_optional(&mut node.input, visitor)
		}
		QueryPlan::Extend(node) => {
			visit_all(&mut node.extend, Folding::Projection, visitor);
			visit_optional(&mut node.input, visitor)
		}
		QueryPlan::Patch(node) => {
			visit_all(&mut node.assignments, Folding::Never, visitor);
			visit_optional(&mut node.input, visitor)
		}
		QueryPlan::Apply(node) => {
			visit_all(&mut node.params, Folding::Whole, visitor);
			visit_optional(&mut node.input, visitor)
		}
		QueryPlan::Generator(node) => {
			visit_all(&mut node.expressions, Folding::Never, visitor);
			Ok(())
		}
		QueryPlan::Window(node) => {
			visit_all(&mut node.group_by, Folding::Projection, visitor);
			visit_all(&mut node.aggregations, Folding::Projection, visitor);
			visit_optional(&mut node.input, visitor)
		}
		QueryPlan::Returning(node) => {
			visit_query(&mut node.post, visitor)?;
			visit_optional(&mut node.pre, visitor)
		}
		QueryPlan::CallFunction(node) => {
			visitor.variable(node.name.text());
			visit_all(&mut node.arguments, Folding::Whole, visitor);
			Ok(())
		}
		QueryPlan::TableScan(_)
		| QueryPlan::TableVirtualScan(_)
		| QueryPlan::ViewScan(_)
		| QueryPlan::RingBufferScan(_)
		| QueryPlan::DictionaryScan(_)
		| QueryPlan::QueueScan(_)
		| QueryPlan::IndexScan(_)
		| QueryPlan::ReturningScan(_)
		| QueryPlan::Environment(_)
		| QueryPlan::RunTests(_)
		| QueryPlan::SharedInput
		| QueryPlan::SharedWindow => Ok(()),
	}
}

fn visit_row_key(key: &RowKey, visitor: &mut dyn PlanVisitor) {
	if let RowKey::Variable(variable) = key {
		visitor.variable(variable.name());
	}
}

fn visit_partition_key(key: &PartitionKey, visitor: &mut dyn PlanVisitor) {
	match key {
		PartitionKey::Constant(_) => {}
		PartitionKey::Variable {
			variable,
			..
		}
		| PartitionKey::InList {
			variable,
			..
		} => visitor.variable(variable.name()),
		PartitionKey::Dictionary {
			key,
			..
		} => visit_partition_key(key, visitor),
		PartitionKey::Range {
			start,
			end,
		} => {
			for bound in [start, end] {
				if let Bound::Included(key) | Bound::Excluded(key) = bound {
					visit_partition_key(key, visitor);
				}
			}
		}
		PartitionKey::In(keys) | PartitionKey::Prefix(keys) => {
			keys.iter().for_each(|key| visit_partition_key(key, visitor))
		}
	}
}
