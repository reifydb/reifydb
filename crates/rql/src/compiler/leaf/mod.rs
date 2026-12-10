// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod assert;
mod mutate;
mod view;

use reifydb_rql_frontend::bump::BumpBox;
use reifydb_value::error::ValueError;

use crate::{
	compiler::{InstructionCompiler, materialize::materialize_query_plan},
	instruction::Instruction,
	nodes,
	plan::physical::PhysicalPlan,
	query::QueryPlan,
};

impl InstructionCompiler {
	#[inline(never)]
	pub(crate) fn compile_leaf(&mut self, plan: PhysicalPlan<'_>) -> Result<(), ValueError> {
		match plan {
			PhysicalPlan::CreateNamespace(node) => {
				self.emit(Instruction::CreateNamespace(node));
				self.emit_output();
			}
			PhysicalPlan::CreateRemoteNamespace(node) => {
				self.emit(Instruction::CreateRemoteNamespace(node));
				self.emit_output();
			}
			PhysicalPlan::CreateTable(node) => {
				self.emit(Instruction::CreateTable(node));
				self.emit_output();
			}
			PhysicalPlan::CreateQueue(node) => {
				self.emit(Instruction::CreateQueue(node));
				self.emit_output();
			}
			PhysicalPlan::CreateRingBuffer(node) => {
				self.emit(Instruction::CreateRingBuffer(node));
				self.emit_output();
			}
			PhysicalPlan::CreateDictionary(node) => {
				self.emit(Instruction::CreateDictionary(node));
				self.emit_output();
			}
			PhysicalPlan::CreateSumType(node) => {
				self.emit(Instruction::CreateSumType(node));
				self.emit_output();
			}
			PhysicalPlan::AlterSequence(node) => {
				self.emit(Instruction::AlterSequence(node));
				self.emit_output();
			}
			PhysicalPlan::AlterIdentity(node) => {
				self.emit(Instruction::AlterIdentity(node));
				self.emit_output();
			}
			PhysicalPlan::CreatePrimaryKey(node) => {
				self.emit(Instruction::CreatePrimaryKey(node));
				self.emit_output();
			}
			PhysicalPlan::CreateColumnProperty(node) => {
				self.emit(Instruction::CreateColumnProperty(node));
				self.emit_output();
			}
			PhysicalPlan::CreateProcedure(node) => {
				self.emit(Instruction::CreateProcedure(node));
				self.emit_output();
			}
			PhysicalPlan::CreateSeries(node) => {
				self.emit(Instruction::CreateSeries(node));
				self.emit_output();
			}
			PhysicalPlan::CreateEvent(node) => {
				self.emit(Instruction::CreateEvent(node));
				self.emit_output();
			}
			PhysicalPlan::CreateSource(node) => {
				self.emit(Instruction::CreateSource(node));
				self.emit_output();
			}
			PhysicalPlan::CreateSink(node) => {
				self.emit(Instruction::CreateSink(node));
				self.emit_output();
			}
			PhysicalPlan::CreateBinding(node) => {
				self.emit(Instruction::CreateBinding(node));
				self.emit_output();
			}
			PhysicalPlan::CreateRelationship(node) => {
				self.emit(Instruction::CreateRelationship(node));
				self.emit_output();
			}
			PhysicalPlan::CreateTest(node) => {
				self.emit(Instruction::CreateTest(node));
				self.emit_output();
			}
			PhysicalPlan::RunTests(node) => {
				self.emit(Instruction::Query(QueryPlan::RunTests(node)));
				self.emit_output();
			}
			PhysicalPlan::CreateMigration(node) => {
				self.emit(Instruction::CreateMigration(node));
				self.emit_output();
			}
			PhysicalPlan::Migrate(node) => {
				self.emit(Instruction::Migrate(node));
				self.emit_output();
			}
			PhysicalPlan::RollbackMigration(node) => {
				self.emit(Instruction::RollbackMigration(node));
				self.emit_output();
			}
			PhysicalPlan::Dispatch(node) => {
				self.emit(Instruction::Dispatch(node));
				self.emit_output();
			}
			PhysicalPlan::DropNamespace(node) => {
				self.emit(Instruction::DropNamespace(node));
				self.emit_output();
			}
			PhysicalPlan::DropTable(node) => {
				self.emit(Instruction::DropTable(node));
				self.emit_output();
			}
			PhysicalPlan::DropView(node) => {
				self.emit(Instruction::DropView(node));
				self.emit_output();
			}
			PhysicalPlan::DropQueue(node) => {
				self.emit(Instruction::DropQueue(node));
				self.emit_output();
			}
			PhysicalPlan::DropRingBuffer(node) => {
				self.emit(Instruction::DropRingBuffer(node));
				self.emit_output();
			}
			PhysicalPlan::DropDictionary(node) => {
				self.emit(Instruction::DropDictionary(node));
				self.emit_output();
			}
			PhysicalPlan::DropSumType(node) => {
				self.emit(Instruction::DropSumType(node));
				self.emit_output();
			}
			PhysicalPlan::DropSeries(node) => {
				self.emit(Instruction::DropSeries(node));
				self.emit_output();
			}
			PhysicalPlan::DropSource(node) => {
				self.emit(Instruction::DropSource(node));
				self.emit_output();
			}
			PhysicalPlan::DropWindowedViewGroup(node) => {
				self.emit(Instruction::DropWindowedViewGroup(node));
				self.emit_output();
			}
			PhysicalPlan::DropDurableSubscription(node) => {
				self.emit(Instruction::DropDurableSubscription(node));
				self.emit_output();
			}
			PhysicalPlan::DropSink(node) => {
				self.emit(Instruction::DropSink(node));
				self.emit_output();
			}
			PhysicalPlan::DropProcedure(node) => {
				self.emit(Instruction::DropProcedure(node));
				self.emit_output();
			}
			PhysicalPlan::DropHandler(node) => {
				self.emit(Instruction::DropHandler(node));
				self.emit_output();
			}
			PhysicalPlan::DropTest(node) => {
				self.emit(Instruction::DropTest(node));
				self.emit_output();
			}
			PhysicalPlan::DropBinding(node) => {
				self.emit(Instruction::DropBinding(node));
				self.emit_output();
			}
			PhysicalPlan::DropRelationship(node) => {
				self.emit(Instruction::DropRelationship(node));
				self.emit_output();
			}
			PhysicalPlan::CreateIdentity(node) => {
				self.emit(Instruction::CreateIdentity(node));
				self.emit_output();
			}
			PhysicalPlan::CreateIdentityAttribute(node) => {
				self.emit(Instruction::CreateIdentityAttribute(node));
				self.emit_output();
			}
			PhysicalPlan::CreateRole(node) => {
				self.emit(Instruction::CreateRole(node));
				self.emit_output();
			}
			PhysicalPlan::Grant(node) => {
				self.emit(Instruction::Grant(node));
				self.emit_output();
			}
			PhysicalPlan::Revoke(node) => {
				self.emit(Instruction::Revoke(node));
				self.emit_output();
			}
			PhysicalPlan::DropIdentity(node) => {
				self.emit(Instruction::DropIdentity(node));
				self.emit_output();
			}
			PhysicalPlan::DropIdentityAttribute(node) => {
				self.emit(Instruction::DropIdentityAttribute(node));
				self.emit_output();
			}
			PhysicalPlan::DropRole(node) => {
				self.emit(Instruction::DropRole(node));
				self.emit_output();
			}
			PhysicalPlan::CreateAuthentication(node) => {
				self.emit(Instruction::CreateAuthentication(node));
				self.emit_output();
			}
			PhysicalPlan::DropAuthentication(node) => {
				self.emit(Instruction::DropAuthentication(node));
				self.emit_output();
			}
			PhysicalPlan::CreatePolicy(node) => {
				self.emit(Instruction::CreatePolicy(node));
				self.emit_output();
			}
			PhysicalPlan::AlterPolicy(node) => {
				self.emit(Instruction::AlterPolicy(node));
				self.emit_output();
			}
			PhysicalPlan::DropPolicy(node) => {
				self.emit(Instruction::DropPolicy(node));
				self.emit_output();
			}
			PhysicalPlan::CreateAuthenticationMethod(node) => {
				self.emit(Instruction::CreateAuthenticationMethod(node));
				self.emit_output();
			}
			PhysicalPlan::AlterAuthenticationMethod(node) => {
				self.emit(Instruction::AlterAuthenticationMethod(node));
				self.emit_output();
			}
			PhysicalPlan::DropAuthenticationMethod(node) => {
				self.emit(Instruction::DropAuthenticationMethod(node));
				self.emit_output();
			}
			PhysicalPlan::CreateDeferredView(node) => self.compile_create_deferred_view(node)?,
			PhysicalPlan::CreateDeferredWindowedViewGroup(node) => {
				self.compile_create_deferred_windowed_view_group(node)?
			}
			PhysicalPlan::CreateDurableSubscription(node) => {
				self.compile_create_durable_subscription(node)?
			}
			PhysicalPlan::CreateTransactionalView(node) => self.compile_create_transactional_view(node)?,
			PhysicalPlan::AlterTable(node) => self.compile_alter_table(node)?,
			PhysicalPlan::AlterRemoteNamespace(node) => {
				self.emit(Instruction::AlterRemoteNamespace(node));
				self.emit_output();
			}
			PhysicalPlan::Delete(node) => self.compile_delete(node)?,
			PhysicalPlan::DeleteRingBuffer(node) => self.compile_delete_ring_buffer(node)?,
			PhysicalPlan::InsertTable(node) => {
				self.emit(Instruction::InsertTable(nodes::mutate::InsertTableNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit_output();
			}
			PhysicalPlan::InsertRingBuffer(node) => {
				self.emit(Instruction::InsertRingBuffer(nodes::mutate::InsertRingBufferNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit_output();
			}
			PhysicalPlan::InsertQueue(node) => self.compile_insert_queue(node)?,
			PhysicalPlan::InsertDictionary(node) => {
				self.emit(Instruction::InsertDictionary(nodes::mutate::InsertDictionaryNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit_output();
			}
			PhysicalPlan::InsertSeries(node) => {
				self.emit(Instruction::InsertSeries(nodes::mutate::InsertSeriesNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit_output();
			}
			PhysicalPlan::DeleteSeries(node) => self.compile_delete_series(node)?,
			PhysicalPlan::Update(node) => {
				self.emit(Instruction::Update(nodes::mutate::UpdateTableNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit_output();
			}
			PhysicalPlan::UpdateRingBuffer(node) => {
				self.emit(Instruction::UpdateRingBuffer(nodes::mutate::UpdateRingBufferNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit_output();
			}
			PhysicalPlan::UpdateSeries(node) => {
				self.emit(Instruction::UpdateSeries(nodes::mutate::UpdateSeriesNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit_output();
			}
			PhysicalPlan::Break => {
				self.compile_break()?;
			}
			PhysicalPlan::Continue => {
				self.compile_continue()?;
			}
			PhysicalPlan::TableScan(node) => {
				self.emit(Instruction::Query(QueryPlan::TableScan(node)));
				self.emit_output();
			}
			PhysicalPlan::TableVirtualScan(node) => {
				self.emit(Instruction::Query(QueryPlan::TableVirtualScan(node)));
				self.emit_output();
			}
			PhysicalPlan::ViewScan(node) => {
				self.emit(Instruction::Query(QueryPlan::ViewScan(node)));
				self.emit_output();
			}
			PhysicalPlan::RingBufferScan(node) => {
				self.emit(Instruction::Query(QueryPlan::RingBufferScan(node)));
				self.emit_output();
			}
			PhysicalPlan::DictionaryScan(node) => {
				self.emit(Instruction::Query(QueryPlan::DictionaryScan(node)));
				self.emit_output();
			}
			PhysicalPlan::SeriesScan(node) => {
				self.emit(Instruction::Query(QueryPlan::SeriesScan(node)));
				self.emit_output();
			}
			PhysicalPlan::QueueScan(node) => {
				self.emit(Instruction::Query(QueryPlan::QueueScan(node)));
				self.emit_output();
			}
			PhysicalPlan::IndexScan(node) => {
				self.emit(Instruction::Query(QueryPlan::IndexScan(node)));
				self.emit_output();
			}
			PhysicalPlan::RowPointLookup(node) => {
				self.emit(Instruction::Query(QueryPlan::RowPointLookup(node)));
				self.emit_output();
			}
			PhysicalPlan::RowListLookup(node) => {
				self.emit(Instruction::Query(QueryPlan::RowListLookup(node)));
				self.emit_output();
			}
			PhysicalPlan::RowRangeScan(node) => {
				self.emit(Instruction::Query(QueryPlan::RowRangeScan(node)));
				self.emit_output();
			}
			PhysicalPlan::RowParameterLookup(node) => {
				self.emit(Instruction::Query(materialize_query_plan(
					PhysicalPlan::RowParameterLookup(node),
				)?));
				self.emit_output();
			}
			PhysicalPlan::PartitionParameterScan(node) => {
				self.emit(Instruction::Query(materialize_query_plan(
					PhysicalPlan::PartitionParameterScan(node),
				)?));
				self.emit_output();
			}
			PhysicalPlan::SeriesParameterScan(node) => {
				self.emit(Instruction::Query(materialize_query_plan(
					PhysicalPlan::SeriesParameterScan(node),
				)?));
				self.emit_output();
			}
			PhysicalPlan::Aggregate(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Aggregate(node))?));
				self.emit_output();
			}
			PhysicalPlan::Distinct(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Distinct(node))?));
				self.emit_output();
			}
			PhysicalPlan::Assert(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Assert(node))?));
				self.emit_output();
			}
			PhysicalPlan::AssertBlock(node) => self.compile_assert_block(node)?,
			PhysicalPlan::Filter(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Filter(node))?));
				self.emit_output();
			}
			PhysicalPlan::Gate(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Gate(node))?));
				self.emit_output();
			}
			PhysicalPlan::Changes(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Changes(node))?));
				self.emit_output();
			}
			PhysicalPlan::JoinInner(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinInner(node))?));
				self.emit_output();
			}
			PhysicalPlan::JoinLeft(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinLeft(node))?));
				self.emit_output();
			}
			PhysicalPlan::JoinNatural(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinNatural(node))?));
				self.emit_output();
			}
			PhysicalPlan::Lookup(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Lookup(node))?));
				self.emit_output();
			}
			PhysicalPlan::Take(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Take(node))?));
				self.emit_output();
			}
			PhysicalPlan::Sort(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Sort(node))?));
				self.emit_output();
			}
			PhysicalPlan::Map(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Map(node))?));
				self.emit_output();
			}
			PhysicalPlan::Extend(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Extend(node))?));
				self.emit_output();
			}
			PhysicalPlan::Patch(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Patch(node))?));
				self.emit_output();
			}
			PhysicalPlan::Apply(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Apply(node))?));
				self.emit_output();
			}
			PhysicalPlan::InlineData(node) => {
				self.emit(Instruction::Query(QueryPlan::InlineData(node)));
				self.emit_output();
			}
			PhysicalPlan::RemoteScan(node) => {
				self.emit(Instruction::Query(QueryPlan::RemoteScan(node)));
				self.emit_output();
			}
			PhysicalPlan::Generator(node) => {
				self.emit(Instruction::Query(QueryPlan::Generator(node)));
				self.emit_output();
			}
			PhysicalPlan::Window(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Window(node))?));
				self.emit_output();
			}
			PhysicalPlan::Variable(node) => {
				self.emit(Instruction::Query(QueryPlan::Variable(node)));
				self.emit_output();
			}
			PhysicalPlan::Environment(node) => {
				self.emit(Instruction::Query(QueryPlan::Environment(node)));
				self.emit_output();
			}
			PhysicalPlan::Scalar(node) => {
				let column = scalar_column(&node);
				self.emit(Instruction::EvalScalar(node));
				self.emit(Instruction::Emit {
					column,
				});
			}
			plan => unreachable!("{plan:?} is compiled by compile_plan"),
		}
		Ok(())
	}
}

fn scalar_column(node: &nodes::ScalarNode) -> String {
	match node {
		nodes::ScalarNode::Expression(alias) => alias.alias.name().to_string(),
		nodes::ScalarNode::Variable(variable) => variable.variable_expr.name().to_string(),
	}
}
