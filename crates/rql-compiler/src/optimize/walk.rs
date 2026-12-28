// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::Expression;
use reifydb_rql_plan::nodes::ScalarNode;

use crate::plan::physical::{
	AppendPhysicalNode, AppendPhysicalSource, PhysicalPlan,
	scripting::{AssignValue, LetValue, ReturnValue},
};

pub fn walk_expressions_mut(
	plan: &mut PhysicalPlan,
	internal: &mut dyn FnMut(&mut Expression),
	projection: &mut dyn FnMut(&mut Expression),
) {
	match plan {
		PhysicalPlan::Aggregate(n) => {
			for e in &mut n.by {
				projection(e);
			}
			for e in &mut n.map {
				projection(e);
			}
			walk_expressions_mut(&mut n.input, internal, projection);
		}
		PhysicalPlan::Assert(n) => {
			if let Some(input) = n.input.as_mut() {
				walk_expressions_mut(input, internal, projection);
			}
		}
		PhysicalPlan::Filter(n) => {
			for e in &mut n.conditions {
				internal(e);
			}
			walk_expressions_mut(&mut n.input, internal, projection);
		}
		PhysicalPlan::Gate(n) => {
			for e in &mut n.conditions {
				internal(e);
			}
			walk_expressions_mut(&mut n.input, internal, projection);
		}
		PhysicalPlan::JoinInner(n) => {
			for e in &mut n.on {
				internal(e);
			}
			walk_expressions_mut(&mut n.left, internal, projection);
			walk_expressions_mut(&mut n.right, internal, projection);
		}
		PhysicalPlan::Returning(n) => {
			walk_expressions_mut(&mut n.post, internal, projection);
			if let Some(pre) = &mut n.pre {
				walk_expressions_mut(pre, internal, projection);
			}
		}
		PhysicalPlan::JoinLeft(n) => {
			for e in &mut n.on {
				internal(e);
			}
			walk_expressions_mut(&mut n.left, internal, projection);
			walk_expressions_mut(&mut n.right, internal, projection);
		}
		PhysicalPlan::JoinNatural(n) => {
			walk_expressions_mut(&mut n.left, internal, projection);
			walk_expressions_mut(&mut n.right, internal, projection);
		}
		PhysicalPlan::Lookup(n) => {
			for e in &mut n.on {
				internal(e);
			}
			walk_expressions_mut(&mut n.left, internal, projection);
			walk_expressions_mut(&mut n.right, internal, projection);
		}
		PhysicalPlan::Take(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::Sort(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::Distinct(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::Changes(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::Map(n) => {
			for e in &mut n.map {
				projection(e);
			}
			if let Some(input) = n.input.as_mut() {
				walk_expressions_mut(input, internal, projection);
			}
		}
		PhysicalPlan::Scalar(ScalarNode::Expression(alias)) => internal(&mut alias.expression),
		PhysicalPlan::Extend(n) => {
			for e in &mut n.extend {
				projection(e);
			}
			if let Some(input) = n.input.as_mut() {
				walk_expressions_mut(input, internal, projection);
			}
		}
		PhysicalPlan::Patch(n) => {
			if let Some(input) = n.input.as_mut() {
				walk_expressions_mut(input, internal, projection);
			}
		}
		PhysicalPlan::Apply(n) => {
			for e in &mut n.params {
				internal(e);
			}
			if let Some(input) = n.input.as_mut() {
				walk_expressions_mut(input, internal, projection);
			}
		}
		PhysicalPlan::Window(n) => {
			for e in &mut n.group_by {
				projection(e);
			}
			for e in &mut n.aggregations {
				projection(e);
			}
			if let Some(input) = n.input.as_mut() {
				walk_expressions_mut(input, internal, projection);
			}
		}
		PhysicalPlan::Conditional(n) => {
			internal(&mut n.condition);
			for child in &mut n.then_branch {
				walk_expressions_mut(child, internal, projection);
			}
			for elif in &mut n.else_ifs {
				internal(&mut elif.condition);
				for child in &mut elif.then_branch {
					walk_expressions_mut(child, internal, projection);
				}
			}
			for child in n.else_branch.iter_mut().flatten() {
				walk_expressions_mut(child, internal, projection);
			}
		}
		PhysicalPlan::Loop(n) => {
			for child in &mut n.body {
				walk_expressions_mut(child, internal, projection);
			}
		}
		PhysicalPlan::While(n) => {
			internal(&mut n.condition);
			for child in &mut n.body {
				walk_expressions_mut(child, internal, projection);
			}
		}
		PhysicalPlan::For(n) => {
			walk_expressions_mut(&mut n.iterable, internal, projection);
			for child in &mut n.body {
				walk_expressions_mut(child, internal, projection);
			}
		}
		PhysicalPlan::DefineFunction(n) => {
			for child in &mut n.body {
				walk_expressions_mut(child, internal, projection);
			}
		}
		PhysicalPlan::DefineClosure(n) => {
			for child in &mut n.body {
				walk_expressions_mut(child, internal, projection);
			}
		}
		PhysicalPlan::Declare(n) => match &mut n.value {
			LetValue::Expression(e) => internal(e),
			LetValue::Statement(plan) => walk_expressions_mut(plan, internal, projection),
			LetValue::EmptyFrame => {}
		},
		PhysicalPlan::Assign(n) => match &mut n.value {
			AssignValue::Expression(e) => internal(e),
			AssignValue::Statement(plan) => walk_expressions_mut(plan, internal, projection),
		},
		PhysicalPlan::Append(n) => match n {
			AppendPhysicalNode::Query {
				left,
				right,
				..
			} => {
				walk_expressions_mut(left, internal, projection);
				walk_expressions_mut(right, internal, projection);
			}
			AppendPhysicalNode::IntoVariable {
				source,
				..
			} => match source {
				AppendPhysicalSource::Statement(plans) => {
					for child in plans {
						walk_expressions_mut(child, internal, projection);
					}
				}
				AppendPhysicalSource::Inline(_) => {}
			},
		},
		PhysicalPlan::CallFunction(n) => {
			for arg in &mut n.arguments {
				internal(arg);
			}
		}
		PhysicalPlan::Return(n) => match &mut n.value {
			Some(ReturnValue::Expression(e)) => internal(e),
			Some(ReturnValue::Statement(plan)) => walk_expressions_mut(plan, internal, projection),
			None => {}
		},

		PhysicalPlan::Delete(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::DeleteRingBuffer(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::DeleteSeries(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::RowPointLookup(n) => walk_expressions_mut(&mut n.fallback, internal, projection),
		PhysicalPlan::RowRangeScan(n) => walk_expressions_mut(&mut n.fallback, internal, projection),
		PhysicalPlan::PartitionParameterScan(n) => walk_expressions_mut(&mut n.scan, internal, projection),
		PhysicalPlan::PendingAccess(n) => walk_expressions_mut(&mut n.chosen, internal, projection),
		PhysicalPlan::SeriesParameterScan(n) => walk_expressions_mut(&mut n.scan, internal, projection),
		PhysicalPlan::InsertTable(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::InsertRingBuffer(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::InsertQueue(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::InsertDictionary(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::InsertSeries(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::Update(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::UpdateRingBuffer(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::UpdateSeries(n) => walk_expressions_mut(&mut n.input, internal, projection),
		PhysicalPlan::CreateDeferredView(n) => walk_expressions_mut(&mut n.as_clause, internal, projection),
		PhysicalPlan::CreateDeferredWindowedViewGroup(n) => {
			for member in n.members.iter_mut() {
				walk_expressions_mut(&mut member.as_clause, internal, projection);
			}
		}
		PhysicalPlan::CreateDurableSubscription(n) => {
			walk_expressions_mut(&mut n.as_clause, internal, projection)
		}
		PhysicalPlan::CreateTransactionalView(n) => {
			walk_expressions_mut(&mut n.as_clause, internal, projection)
		}

		PhysicalPlan::AssertBlock(_)
		| PhysicalPlan::IndexScan(_)
		| PhysicalPlan::TableScan(_)
		| PhysicalPlan::TableVirtualScan(_)
		| PhysicalPlan::ViewScan(_)
		| PhysicalPlan::RingBufferScan(_)
		| PhysicalPlan::DictionaryScan(_)
		| PhysicalPlan::SeriesScan(_)
		| PhysicalPlan::QueueScan(_)
		| PhysicalPlan::Generator(_)
		| PhysicalPlan::InlineData(_)
		| PhysicalPlan::RemoteScan(_)
		| PhysicalPlan::Variable(_)
		| PhysicalPlan::ReturningScan(_)
		| PhysicalPlan::Scalar(ScalarNode::Variable(_))
		| PhysicalPlan::Environment(_)
		| PhysicalPlan::Break
		| PhysicalPlan::Continue
		| PhysicalPlan::CreateNamespace(_)
		| PhysicalPlan::CreateRemoteNamespace(_)
		| PhysicalPlan::CreateTable(_)
		| PhysicalPlan::CreateRingBuffer(_)
		| PhysicalPlan::CreateQueue(_)
		| PhysicalPlan::CreateDictionary(_)
		| PhysicalPlan::CreateSumType(_)
		| PhysicalPlan::CreatePrimaryKey(_)
		| PhysicalPlan::CreateColumnProperty(_)
		| PhysicalPlan::CreateProcedure(_)
		| PhysicalPlan::CreateEvent(_)
		| PhysicalPlan::CreateSeries(_)
		| PhysicalPlan::CreateSource(_)
		| PhysicalPlan::CreateSink(_)
		| PhysicalPlan::CreateBinding(_)
		| PhysicalPlan::CreateRelationship(_)
		| PhysicalPlan::CreateTest(_)
		| PhysicalPlan::RunTests(_)
		| PhysicalPlan::CreateMigration(_)
		| PhysicalPlan::Migrate(_)
		| PhysicalPlan::RollbackMigration(_)
		| PhysicalPlan::Dispatch(_)
		| PhysicalPlan::DropNamespace(_)
		| PhysicalPlan::DropTable(_)
		| PhysicalPlan::DropView(_)
		| PhysicalPlan::DropRingBuffer(_)
		| PhysicalPlan::DropQueue(_)
		| PhysicalPlan::DropDictionary(_)
		| PhysicalPlan::DropSumType(_)
		| PhysicalPlan::DropSeries(_)
		| PhysicalPlan::DropSource(_)
		| PhysicalPlan::DropSink(_)
		| PhysicalPlan::DropWindowedViewGroup(_)
		| PhysicalPlan::DropDurableSubscription(_)
		| PhysicalPlan::DropProcedure(_)
		| PhysicalPlan::DropRelationship(_)
		| PhysicalPlan::DropPrimaryKey(_)
		| PhysicalPlan::DropHandler(_)
		| PhysicalPlan::DropTest(_)
		| PhysicalPlan::DropBinding(_)
		| PhysicalPlan::AlterSequence(_)
		| PhysicalPlan::AlterTable(_)
		| PhysicalPlan::AlterRemoteNamespace(_)
		| PhysicalPlan::AlterIdentity(_)
		| PhysicalPlan::CreateIdentity(_)
		| PhysicalPlan::CreateIdentityAttribute(_)
		| PhysicalPlan::CreateRole(_)
		| PhysicalPlan::Grant(_)
		| PhysicalPlan::Revoke(_)
		| PhysicalPlan::DropIdentity(_)
		| PhysicalPlan::DropIdentityAttribute(_)
		| PhysicalPlan::DropRole(_)
		| PhysicalPlan::CreateAuthentication(_)
		| PhysicalPlan::DropAuthentication(_)
		| PhysicalPlan::CreatePolicy(_)
		| PhysicalPlan::AlterPolicy(_)
		| PhysicalPlan::DropPolicy(_)
		| PhysicalPlan::CreateAuthenticationMethod(_)
		| PhysicalPlan::AlterAuthenticationMethod(_)
		| PhysicalPlan::DropAuthenticationMethod(_) => {}
	}
}
