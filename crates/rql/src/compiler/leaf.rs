// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::bump::BumpBox;
use reifydb_value::error::ValueError;

use crate::{
	compiler::{
		InstructionCompiler,
		instruction::{compile_view_storage_kind, hidden_queue_column},
		materialize::{materialize_as_clause_plan, materialize_query_plan},
	},
	instruction::Instruction,
	nodes,
	plan::{physical, physical::PhysicalPlan},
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
			PhysicalPlan::CreateDeferredView(node) => {
				self.emit(Instruction::CreateDeferredView(nodes::create::CreateDeferredViewNode {
					namespace: node.namespace,
					view: node.view,
					if_not_exists: node.if_not_exists,
					columns: node.columns,
					as_clause: Box::new(materialize_as_clause_plan(BumpBox::into_inner(
						node.as_clause,
					))?),
					storage_kind: compile_view_storage_kind(node.storage_kind),
					ttl: node.ttl,
					persistent: node.persistent,
					ttl_eviction: node.ttl_eviction,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateDeferredWindowedViewGroup(node) => {
				let mut members = Vec::with_capacity(node.members.len());
				for member in node.members {
					members.push(nodes::create::WindowedViewGroupMember {
						namespace: member.namespace,
						view: member.view,
						duration: member.duration,
						ttl: member.ttl,
						persistent: member.persistent,
						ttl_eviction: member.ttl_eviction,
						as_clause: materialize_as_clause_plan(BumpBox::into_inner(
							member.as_clause,
						))?,
					});
				}
				self.emit(Instruction::CreateDeferredWindowedViewGroup(
					nodes::create::CreateDeferredWindowedViewGroupNode {
						namespace: node.namespace,
						group: node.group,
						columns: node.columns,
						storage_kind: compile_view_storage_kind(node.storage_kind),
						members,
					},
				));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::CreateTransactionalView(node) => {
				self.emit(Instruction::CreateTransactionalView(
					nodes::create::CreateTransactionalViewNode {
						namespace: node.namespace,
						view: node.view,
						if_not_exists: node.if_not_exists,
						columns: node.columns,
						as_clause: Box::new(materialize_as_clause_plan(BumpBox::into_inner(
							node.as_clause,
						))?),
						storage_kind: compile_view_storage_kind(node.storage_kind),
						ttl: node.ttl,
						persistent: node.persistent,
					},
				));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::AlterTable(node) => {
				self.emit(Instruction::AlterTable(nodes::create::AlterTableNode {
					namespace: node.namespace,
					table: node.table,
					action: match node.action {
						physical::AlterTableAction::AddColumn {
							column,
						} => nodes::create::AlterTableAction::AddColumn {
							column,
						},
						physical::AlterTableAction::DropColumn {
							column,
						} => nodes::create::AlterTableAction::DropColumn {
							column,
						},
						physical::AlterTableAction::RenameColumn {
							old_name,
							new_name,
						} => nodes::create::AlterTableAction::RenameColumn {
							old_name,
							new_name,
						},
						physical::AlterTableAction::DropPartition {
							values,
							remove_registry,
						} => nodes::create::AlterTableAction::DropPartition {
							values,
							remove_registry,
						},
					},
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::AlterRemoteNamespace(node) => {
				self.emit(Instruction::AlterRemoteNamespace(node));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::Delete(node) => {
				self.emit(Instruction::Delete(nodes::mutate::DeleteTableNode {
					input: node
						.input
						.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
						.transpose()?,
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
			PhysicalPlan::DeleteRingBuffer(node) => {
				self.emit(Instruction::DeleteRingBuffer(nodes::mutate::DeleteRingBufferNode {
					input: node
						.input
						.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
						.transpose()?,
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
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
			PhysicalPlan::InsertQueue(node) => {
				let has_deduplication = node.deduplication_key.is_some();
				let has_not_before = node.not_before.is_some();
				let input = materialize_query_plan(BumpBox::into_inner(node.input))?;
				let input = if has_deduplication || has_not_before {
					let mut extend = Vec::with_capacity(2);
					if let Some(expression) = node.deduplication_key {
						extend.push(hidden_queue_column(
							nodes::QUEUE_DEDUPLICATION_KEY_FIELD,
							expression,
						));
					}
					if let Some(expression) = node.not_before {
						extend.push(hidden_queue_column(
							nodes::QUEUE_NOT_BEFORE_FIELD,
							expression,
						));
					}
					QueryPlan::Extend(nodes::ExtendNode {
						input: Some(Box::new(input)),
						extend,
					})
				} else {
					input
				};
				self.emit(Instruction::InsertQueue(nodes::mutate::InsertQueueNode {
					input: Box::new(input),
					target: node.target,
					has_deduplication,
					has_not_before,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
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
			PhysicalPlan::DeleteSeries(node) => {
				self.emit(Instruction::DeleteSeries(nodes::mutate::DeleteSeriesNode {
					input: node
						.input
						.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
						.transpose()?,
					target: node.target,
					returning: node.returning,
				}));
				self.emit(Instruction::Emit);
			}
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
			PhysicalPlan::AssertBlock(node) => {
				let expect_error = node.expect_error;
				self.emit(Instruction::AssertBlock(nodes::AssertBlockNode {
					rql: node.rql,
					expect_error: node.expect_error,
					message: node.message,
				}));
				if expect_error {
					self.emit(Instruction::Pop);
				}
			}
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
