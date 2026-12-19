// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::error::diagnostic::query;
use reifydb_rql_plan::{nodes, query::QueryPlan};
use reifydb_rql_syntax::bump::BumpBox;
use reifydb_value::{
	error,
	error::{Diagnostic, ValueError},
	fragment::Fragment,
};

use crate::plan::{physical, physical::PhysicalPlan};

pub(crate) fn is_write(plan: &PhysicalPlan<'_>) -> bool {
	matches!(
		plan,
		PhysicalPlan::InsertTable(_)
			| PhysicalPlan::InsertRingBuffer(_)
			| PhysicalPlan::InsertQueue(_)
			| PhysicalPlan::InsertDictionary(_)
			| PhysicalPlan::InsertSeries(_)
			| PhysicalPlan::Update(_)
			| PhysicalPlan::UpdateRingBuffer(_)
			| PhysicalPlan::UpdateSeries(_)
			| PhysicalPlan::Delete(_)
			| PhysicalPlan::DeleteRingBuffer(_)
			| PhysicalPlan::DeleteSeries(_)
	)
}

pub(crate) fn materialize_query_plan(plan: PhysicalPlan<'_>) -> Result<QueryPlan, ValueError> {
	materialize_query_plan_with(plan, |kind| query::not_a_query_input(Fragment::None, kind))
}

pub(crate) fn materialize_as_clause_plan(plan: PhysicalPlan<'_>) -> Result<QueryPlan, ValueError> {
	materialize_query_plan_with(plan, |kind| query::as_clause_not_query(Fragment::None, kind))
}

pub(crate) fn materialize_query_plan_with(
	plan: PhysicalPlan<'_>,
	not_query: impl FnOnce(&str) -> Diagnostic,
) -> Result<QueryPlan, ValueError> {
	Ok(match plan {
		PhysicalPlan::TableScan(node) => QueryPlan::TableScan(node),
		PhysicalPlan::TableVirtualScan(node) => QueryPlan::TableVirtualScan(node),
		PhysicalPlan::ViewScan(node) => QueryPlan::ViewScan(node),
		PhysicalPlan::RingBufferScan(node) => QueryPlan::RingBufferScan(node),
		PhysicalPlan::DictionaryScan(node) => QueryPlan::DictionaryScan(node),
		PhysicalPlan::SeriesScan(node) => QueryPlan::SeriesScan(node),
		PhysicalPlan::QueueScan(node) => QueryPlan::QueueScan(node),
		PhysicalPlan::IndexScan(node) => QueryPlan::IndexScan(node),
		PhysicalPlan::RowPointLookup(node) => QueryPlan::RowPointLookup(node),
		PhysicalPlan::RowListLookup(node) => QueryPlan::RowListLookup(node),
		PhysicalPlan::RowRangeScan(node) => QueryPlan::RowRangeScan(node),
		PhysicalPlan::RowParameterLookup(node) => {
			QueryPlan::RowParameterLookup(nodes::RowParameterLookupNode {
				source: node.source,
				predicate: node.predicate,
				fallback: Box::new(materialize_query_plan(BumpBox::into_inner(node.fallback))?),
			})
		}
		PhysicalPlan::PartitionParameterScan(node) => {
			QueryPlan::PartitionParameterScan(nodes::PartitionParameterScanNode {
				keys: node.keys,
				scan: Box::new(materialize_query_plan(BumpBox::into_inner(node.scan))?),
			})
		}
		PhysicalPlan::SeriesParameterScan(node) => {
			QueryPlan::SeriesParameterScan(nodes::SeriesParameterScanNode {
				starts: node.starts,
				ends: node.ends,
				partition_keys: node.partition_keys,
				scan: Box::new(materialize_query_plan(BumpBox::into_inner(node.scan))?),
			})
		}
		PhysicalPlan::InlineData(node) => QueryPlan::InlineData(node),
		PhysicalPlan::RemoteScan(node) => QueryPlan::RemoteScan(node),
		PhysicalPlan::Generator(node) => QueryPlan::Generator(node),
		PhysicalPlan::Variable(node) => QueryPlan::Variable(node),
		PhysicalPlan::ReturningScan(node) => QueryPlan::ReturningScan(node),
		PhysicalPlan::Returning(node) => QueryPlan::Returning(nodes::ReturningNode {
			post: Box::new(materialize_query_plan(BumpBox::into_inner(node.post))?),
			pre: node
				.pre
				.map(|pre| materialize_query_plan(BumpBox::into_inner(pre)).map(Box::new))
				.transpose()?,
		}),
		PhysicalPlan::Environment(node) => QueryPlan::Environment(node),
		PhysicalPlan::Scalar(node) => node.into_query_plan(),

		PhysicalPlan::Aggregate(node) => QueryPlan::Aggregate(nodes::AggregateNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			by: node.by,
			map: node.map,
			with: node.with,
		}),
		PhysicalPlan::Distinct(node) => QueryPlan::Distinct(nodes::DistinctNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			columns: node.columns,
			with: node.with,
		}),
		PhysicalPlan::Assert(node) => QueryPlan::Assert(nodes::AssertNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			conditions: node.conditions,
			message: node.message,
		}),
		PhysicalPlan::Filter(node) => QueryPlan::Filter(nodes::FilterNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			conditions: node.conditions,
		}),
		PhysicalPlan::Changes(node) => QueryPlan::Changes(nodes::ChangesNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			with: node.with,
			fragment: node.fragment,
		}),
		PhysicalPlan::Gate(node) => QueryPlan::Gate(nodes::GateNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			conditions: node.conditions,
		}),
		PhysicalPlan::JoinInner(node) => QueryPlan::JoinInner(nodes::JoinInnerNode {
			left: Box::new(materialize_query_plan(BumpBox::into_inner(node.left))?),
			right: Box::new(materialize_query_plan(BumpBox::into_inner(node.right))?),
			on: node.on,
			alias: node.alias,
			with: node.with,
		}),
		PhysicalPlan::JoinLeft(node) => QueryPlan::JoinLeft(nodes::JoinLeftNode {
			left: Box::new(materialize_query_plan(BumpBox::into_inner(node.left))?),
			right: Box::new(materialize_query_plan(BumpBox::into_inner(node.right))?),
			on: node.on,
			alias: node.alias,
			with: node.with,
		}),
		PhysicalPlan::JoinNatural(node) => QueryPlan::JoinNatural(nodes::JoinNaturalNode {
			left: Box::new(materialize_query_plan(BumpBox::into_inner(node.left))?),
			right: Box::new(materialize_query_plan(BumpBox::into_inner(node.right))?),
			join_type: node.join_type,
			fragment: node.fragment,
			alias: node.alias,
			with: node.with,
		}),
		PhysicalPlan::Lookup(node) => QueryPlan::Lookup(nodes::LookupNode {
			left: Box::new(materialize_query_plan(BumpBox::into_inner(node.left))?),
			right: Box::new(materialize_query_plan(BumpBox::into_inner(node.right))?),
			on: node.on,
			alias: Some(node.alias),
			join_type: node.join_type,
			with: node.with,
		}),
		PhysicalPlan::Take(node) => QueryPlan::Take(nodes::TakeNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			take: node.take,
		}),
		PhysicalPlan::Sort(node) => QueryPlan::Sort(nodes::SortNode {
			input: Box::new(materialize_query_plan(BumpBox::into_inner(node.input))?),
			by: node.by,
		}),
		PhysicalPlan::Map(node) => QueryPlan::Map(nodes::MapNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			map: node.map,
			forward: node.forward,
		}),
		PhysicalPlan::Extend(node) => QueryPlan::Extend(nodes::ExtendNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			extend: node.extend,
		}),
		PhysicalPlan::Patch(node) => QueryPlan::Patch(nodes::PatchNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			assignments: node.assignments,
			forward: node.forward,
		}),
		PhysicalPlan::Apply(node) => QueryPlan::Apply(nodes::ApplyNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			operator: node.operator,
			params: node.params,
			with: node.with,
		}),
		PhysicalPlan::Window(node) => QueryPlan::Window(nodes::WindowNode {
			input: node
				.input
				.map(|i| materialize_query_plan(BumpBox::into_inner(i)).map(Box::new))
				.transpose()?,
			group_by: node.group_by,
			aggregations: node.aggregations,
			with: node.with,
			fragment: node.fragment,
		}),

		PhysicalPlan::Append(physical::AppendPhysicalNode::Query {
			fragment,
			left,
			right,
		}) => QueryPlan::Append(nodes::AppendQueryNode {
			fragment,
			left: Box::new(materialize_query_plan(BumpBox::into_inner(left))?),
			right: Box::new(materialize_query_plan(BumpBox::into_inner(right))?),
		}),

		PhysicalPlan::RunTests(node) => QueryPlan::RunTests(node),

		PhysicalPlan::CallFunction(node) => QueryPlan::CallFunction(nodes::CallFunctionNode {
			name: node.name,
			arguments: node.arguments,
			is_procedure_call: node.is_procedure_call,
		}),

		other => {
			let kind = physical_plan_kind_name(&other);
			return Err(error!(not_query(kind)));
		}
	})
}

fn physical_plan_kind_name(plan: &PhysicalPlan<'_>) -> &'static str {
	match plan {
		PhysicalPlan::CreateDeferredView(_) => "CREATE DEFERRED VIEW",
		PhysicalPlan::CreateDeferredWindowedViewGroup(_) => "CREATE DEFERRED WINDOWED VIEW GROUP",
		PhysicalPlan::CreateDurableSubscription(_) => "CREATE DURABLE SUBSCRIPTION",
		PhysicalPlan::CreateTransactionalView(_) => "CREATE TRANSACTIONAL VIEW",
		PhysicalPlan::CreateNamespace(_) => "CREATE NAMESPACE",
		PhysicalPlan::CreateRemoteNamespace(_) => "CREATE REMOTE NAMESPACE",
		PhysicalPlan::CreateTable(_) => "CREATE TABLE",
		PhysicalPlan::CreateRingBuffer(_) => "CREATE RING BUFFER",
		PhysicalPlan::CreateQueue(_) => "CREATE QUEUE",
		PhysicalPlan::CreateDictionary(_) => "CREATE DICTIONARY",
		PhysicalPlan::CreateSumType(_) => "CREATE SUM TYPE",
		PhysicalPlan::CreatePrimaryKey(_) => "CREATE PRIMARY KEY",
		PhysicalPlan::CreateColumnProperty(_) => "CREATE COLUMN PROPERTY",
		PhysicalPlan::CreateProcedure(_) => "CREATE PROCEDURE",
		PhysicalPlan::CreateEvent(_) => "CREATE EVENT",
		PhysicalPlan::CreateSeries(_) => "CREATE SERIES",
		PhysicalPlan::CreateSource(_) => "CREATE SOURCE",
		PhysicalPlan::CreateSink(_) => "CREATE SINK",
		PhysicalPlan::CreateBinding(_) => "CREATE BINDING",
		PhysicalPlan::CreateTest(_) => "CREATE TEST",
		PhysicalPlan::CreateMigration(_) => "CREATE MIGRATION",
		PhysicalPlan::Migrate(_) => "MIGRATE",
		PhysicalPlan::RollbackMigration(_) => "ROLLBACK MIGRATION",
		PhysicalPlan::Dispatch(_) => "DISPATCH",
		PhysicalPlan::DropNamespace(_) => "DROP NAMESPACE",
		PhysicalPlan::DropTable(_) => "DROP TABLE",
		PhysicalPlan::DropView(_) => "DROP VIEW",
		PhysicalPlan::DropRingBuffer(_) => "DROP RING BUFFER",
		PhysicalPlan::DropQueue(_) => "DROP QUEUE",
		PhysicalPlan::DropDictionary(_) => "DROP DICTIONARY",
		PhysicalPlan::DropSumType(_) => "DROP SUM TYPE",
		PhysicalPlan::DropSeries(_) => "DROP SERIES",
		PhysicalPlan::DropSource(_) => "DROP SOURCE",
		PhysicalPlan::DropSink(_) => "DROP SINK",
		PhysicalPlan::DropWindowedViewGroup(_) => "DROP WINDOWED VIEW GROUP",
		PhysicalPlan::DropDurableSubscription(_) => "DROP DURABLE SUBSCRIPTION",
		PhysicalPlan::DropProcedure(_) => "DROP PROCEDURE",
		PhysicalPlan::DropHandler(_) => "DROP HANDLER",
		PhysicalPlan::DropTest(_) => "DROP TEST",
		PhysicalPlan::DropBinding(_) => "DROP BINDING",
		PhysicalPlan::AlterSequence(_) => "ALTER SEQUENCE",
		PhysicalPlan::AlterTable(_) => "ALTER TABLE",
		PhysicalPlan::AlterRemoteNamespace(_) => "ALTER REMOTE NAMESPACE",
		PhysicalPlan::AlterIdentity(_) => "ALTER USER",
		PhysicalPlan::Delete(_) | PhysicalPlan::DeleteRingBuffer(_) | PhysicalPlan::DeleteSeries(_) => "DELETE",
		PhysicalPlan::InsertTable(_)
		| PhysicalPlan::InsertRingBuffer(_)
		| PhysicalPlan::InsertQueue(_)
		| PhysicalPlan::InsertDictionary(_)
		| PhysicalPlan::InsertSeries(_) => "INSERT",
		PhysicalPlan::Update(_) | PhysicalPlan::UpdateRingBuffer(_) | PhysicalPlan::UpdateSeries(_) => "UPDATE",
		PhysicalPlan::CreateIdentity(_) => "CREATE IDENTITY",
		PhysicalPlan::CreateIdentityAttribute(_) => "CREATE USER ATTRIBUTE",
		PhysicalPlan::CreateRole(_) => "CREATE ROLE",
		PhysicalPlan::Grant(_) => "GRANT",
		PhysicalPlan::Revoke(_) => "REVOKE",
		PhysicalPlan::DropIdentity(_) => "DROP IDENTITY",
		PhysicalPlan::DropIdentityAttribute(_) => "DROP USER ATTRIBUTE",
		PhysicalPlan::DropRole(_) => "DROP ROLE",
		PhysicalPlan::CreateAuthentication(_) => "CREATE AUTHENTICATION",
		PhysicalPlan::DropAuthentication(_) => "DROP AUTHENTICATION",
		PhysicalPlan::CreatePolicy(_) => "CREATE POLICY",
		PhysicalPlan::AlterPolicy(_) => "ALTER POLICY",
		PhysicalPlan::DropPolicy(_) => "DROP POLICY",
		PhysicalPlan::CreateAuthenticationMethod(_) => "CREATE AUTHENTICATION METHOD",
		PhysicalPlan::AlterAuthenticationMethod(_) => "ALTER AUTHENTICATION METHOD",
		PhysicalPlan::DropAuthenticationMethod(_) => "DROP AUTHENTICATION METHOD",
		_ => "non-query statement",
	}
}

pub(crate) fn materialize_returning(
	returning: Option<BumpBox<'_, PhysicalPlan<'_>>>,
) -> Result<Option<Box<QueryPlan>>, ValueError> {
	let Some(plan) = returning else {
		return Ok(None);
	};
	Ok(Some(Box::new(materialize_query_plan(BumpBox::into_inner(plan))?)))
}
