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
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateRemoteNamespace(node) => {
				self.emit(Instruction::CreateRemoteNamespace(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateTable(node) => {
				self.emit(Instruction::CreateTable(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateQueue(node) => {
				self.emit(Instruction::CreateQueue(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateRingBuffer(node) => {
				self.emit(Instruction::CreateRingBuffer(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateDictionary(node) => {
				self.emit(Instruction::CreateDictionary(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateSumType(node) => {
				self.emit(Instruction::CreateSumType(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::AlterSequence(node) => {
				self.emit(Instruction::AlterSequence(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::AlterIdentity(node) => {
				self.emit(Instruction::AlterIdentity(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreatePrimaryKey(node) => {
				self.emit(Instruction::CreatePrimaryKey(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateColumnProperty(node) => {
				self.emit(Instruction::CreateColumnProperty(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateProcedure(node) => {
				self.emit(Instruction::CreateProcedure(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateSeries(node) => {
				self.emit(Instruction::CreateSeries(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateEvent(node) => {
				self.emit(Instruction::CreateEvent(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateSource(node) => {
				self.emit(Instruction::CreateSource(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateSink(node) => {
				self.emit(Instruction::CreateSink(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateBinding(node) => {
				self.emit(Instruction::CreateBinding(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateRelationship(node) => {
				self.emit(Instruction::CreateRelationship(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateTest(node) => {
				self.emit(Instruction::CreateTest(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::RunTests(node) => {
				self.emit(Instruction::Query(QueryPlan::RunTests(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateMigration(node) => {
				self.emit(Instruction::CreateMigration(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Migrate(node) => {
				self.emit(Instruction::Migrate(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::RollbackMigration(node) => {
				self.emit(Instruction::RollbackMigration(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Dispatch(node) => {
				self.emit(Instruction::Dispatch(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropNamespace(node) => {
				self.emit(Instruction::DropNamespace(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropTable(node) => {
				self.emit(Instruction::DropTable(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropView(node) => {
				self.emit(Instruction::DropView(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropQueue(node) => {
				self.emit(Instruction::DropQueue(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropRingBuffer(node) => {
				self.emit(Instruction::DropRingBuffer(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropDictionary(node) => {
				self.emit(Instruction::DropDictionary(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropSumType(node) => {
				self.emit(Instruction::DropSumType(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropSeries(node) => {
				self.emit(Instruction::DropSeries(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropSource(node) => {
				self.emit(Instruction::DropSource(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropWindowedViewGroup(node) => {
				self.emit(Instruction::DropWindowedViewGroup(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropSink(node) => {
				self.emit(Instruction::DropSink(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropProcedure(node) => {
				self.emit(Instruction::DropProcedure(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropHandler(node) => {
				self.emit(Instruction::DropHandler(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropTest(node) => {
				self.emit(Instruction::DropTest(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropBinding(node) => {
				self.emit(Instruction::DropBinding(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropRelationship(node) => {
				self.emit(Instruction::DropRelationship(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateIdentity(node) => {
				self.emit(Instruction::CreateIdentity(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateIdentityAttribute(node) => {
				self.emit(Instruction::CreateIdentityAttribute(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateRole(node) => {
				self.emit(Instruction::CreateRole(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Grant(node) => {
				self.emit(Instruction::Grant(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Revoke(node) => {
				self.emit(Instruction::Revoke(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropIdentity(node) => {
				self.emit(Instruction::DropIdentity(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropIdentityAttribute(node) => {
				self.emit(Instruction::DropIdentityAttribute(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropRole(node) => {
				self.emit(Instruction::DropRole(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateAuthentication(node) => {
				self.emit(Instruction::CreateAuthentication(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropAuthentication(node) => {
				self.emit(Instruction::DropAuthentication(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreatePolicy(node) => {
				self.emit(Instruction::CreatePolicy(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::AlterPolicy(node) => {
				self.emit(Instruction::AlterPolicy(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropPolicy(node) => {
				self.emit(Instruction::DropPolicy(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateAuthenticationMethod(node) => {
				self.emit(Instruction::CreateAuthenticationMethod(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::AlterAuthenticationMethod(node) => {
				self.emit(Instruction::AlterAuthenticationMethod(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DropAuthenticationMethod(node) => {
				self.emit(Instruction::DropAuthenticationMethod(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateDeferredView(node) => self.compile_create_deferred_view(node)?,
			PhysicalPlan::CreateDeferredWindowedViewGroup(node) => {
				self.compile_create_deferred_windowed_view_group(node)?
			}
			PhysicalPlan::CreateTransactionalView(node) => self.compile_create_transactional_view(node)?,
			PhysicalPlan::AlterTable(node) => self.compile_alter_table(node)?,
			PhysicalPlan::AlterRemoteNamespace(node) => {
				self.emit(Instruction::AlterRemoteNamespace(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Delete(node) => self.compile_delete(node)?,
			PhysicalPlan::DeleteRingBuffer(node) => self.compile_delete_ring_buffer(node)?,
			PhysicalPlan::InsertTable(node) => {
				self.emit(Instruction::InsertTable(nodes::mutate::InsertTableNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::InsertRingBuffer(node) => {
				self.emit(Instruction::InsertRingBuffer(nodes::mutate::InsertRingBufferNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::InsertQueue(node) => self.compile_insert_queue(node)?,
			PhysicalPlan::InsertDictionary(node) => {
				self.emit(Instruction::InsertDictionary(nodes::mutate::InsertDictionaryNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::InsertSeries(node) => {
				self.emit(Instruction::InsertSeries(nodes::mutate::InsertSeriesNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DeleteSeries(node) => self.compile_delete_series(node)?,
			PhysicalPlan::Update(node) => {
				self.emit(Instruction::Update(nodes::mutate::UpdateTableNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::UpdateRingBuffer(node) => {
				self.emit(Instruction::UpdateRingBuffer(nodes::mutate::UpdateRingBufferNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::UpdateSeries(node) => {
				self.emit(Instruction::UpdateSeries(nodes::mutate::UpdateSeriesNode {
					input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Break => {
				self.compile_break()?;
			}
			PhysicalPlan::Continue => {
				self.compile_continue()?;
			}
			PhysicalPlan::TableScan(node) => {
				self.emit(Instruction::Query(QueryPlan::TableScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::TableVirtualScan(node) => {
				self.emit(Instruction::Query(QueryPlan::TableVirtualScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::ViewScan(node) => {
				self.emit(Instruction::Query(QueryPlan::ViewScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::RingBufferScan(node) => {
				self.emit(Instruction::Query(QueryPlan::RingBufferScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DictionaryScan(node) => {
				self.emit(Instruction::Query(QueryPlan::DictionaryScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::SeriesScan(node) => {
				self.emit(Instruction::Query(QueryPlan::SeriesScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::QueueScan(node) => {
				self.emit(Instruction::Query(QueryPlan::QueueScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::IndexScan(node) => {
				self.emit(Instruction::Query(QueryPlan::IndexScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::RowPointLookup(node) => {
				self.emit(Instruction::Query(QueryPlan::RowPointLookup(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::RowListLookup(node) => {
				self.emit(Instruction::Query(QueryPlan::RowListLookup(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::RowRangeScan(node) => {
				self.emit(Instruction::Query(QueryPlan::RowRangeScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::RowParameterLookup(node) => {
				self.emit(Instruction::Query(materialize_query_plan(
					PhysicalPlan::RowParameterLookup(node),
				)?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::PartitionParameterScan(node) => {
				self.emit(Instruction::Query(materialize_query_plan(
					PhysicalPlan::PartitionParameterScan(node),
				)?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::SeriesParameterScan(node) => {
				self.emit(Instruction::Query(materialize_query_plan(
					PhysicalPlan::SeriesParameterScan(node),
				)?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Aggregate(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Aggregate(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Distinct(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Distinct(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Assert(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Assert(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::AssertBlock(node) => self.compile_assert_block(node)?,
			PhysicalPlan::Filter(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Filter(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Gate(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Gate(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Changes(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Changes(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::JoinInner(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinInner(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::JoinLeft(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinLeft(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::JoinNatural(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::JoinNatural(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Lookup(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Lookup(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Take(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Take(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Sort(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Sort(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Map(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Map(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Extend(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Extend(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Patch(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Patch(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Apply(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Apply(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::InlineData(node) => {
				self.emit(Instruction::Query(QueryPlan::InlineData(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::RemoteScan(node) => {
				self.emit(Instruction::Query(QueryPlan::RemoteScan(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Generator(node) => {
				self.emit(Instruction::Query(QueryPlan::Generator(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Window(node) => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Window(node))?));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Variable(node) => {
				self.emit(Instruction::Query(QueryPlan::Variable(node)));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Environment(node) => {
				self.emit(Instruction::Query(QueryPlan::Environment(node)));
				self.emit(Instruction::Emit);
			}
			plan => unreachable!("{plan:?} is compiled by compile_plan"),
		}
		Ok(())
	}
}
