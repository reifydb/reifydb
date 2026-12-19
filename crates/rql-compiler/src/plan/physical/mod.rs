// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::plan::physical::{
	mutate::node::{
		DeleteRingBufferNode, DeleteSeriesNode, DeleteTableNode, InsertDictionaryNode, InsertQueueNode,
		InsertRingBufferNode, InsertSeriesNode, InsertTableNode, UpdateRingBufferNode, UpdateSeriesNode,
		UpdateTableNode,
	},
	scripting::{
		AssignNode, CallFunctionNode, ConditionalNode, DeclareNode, DefineClosureNode, DefineFunctionNode,
		ForNode, LoopNode, ReturnNode, WhileNode,
	},
};
pub(crate) mod compile;
pub(crate) mod join;
pub(crate) mod query;
pub(crate) mod scripting;
pub(crate) mod security;
pub(crate) mod source;
pub(crate) mod statement;
pub(crate) mod transform;

pub mod alter;
pub mod create;
pub mod drop;
pub mod mutate;

use reifydb_catalog::catalog::{Catalog, table::TableColumnToCreate, view::ViewColumnToCreate};
use reifydb_core::{
	common::JoinType,
	interface::{
		catalog::{namespace::Namespace, ringbuffer::EvictionVisibility},
		resolved::{ResolvedNamespace, column::ResolvedColumn, object::ResolvedObject},
	},
	operator_with::{AggregateWith, ApplyWith, ChangesWith, DistinctWith, JoinWith, LookupWith, WindowWith},
	row::Ttl,
	sort::SortKey,
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{
	nodes,
	nodes::{
		DictionaryScanNode, EnvironmentNode, GeneratorNode, IndexScanNode, InlineDataNode, PartitionKey,
		QueueScanNode, RingBufferScanNode, RowKeyPredicate, RowListLookupNode, RowPointLookupNode,
		RowRangeScanNode, SeriesBound, SeriesScanNode, TableScanNode, TableVirtualScanNode, VariableNode,
		ViewScanNode,
		create::{
			AlterSequenceNode, CompiledViewStorageKind, CreateDictionaryNode, CreateNamespaceNode,
			CreateQueueNode, CreateRingBufferNode, CreateSumTypeNode, CreateTableNode,
		},
	},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, value::system_columns::SystemColumn};
use tracing::instrument;

use crate::plan::logical::LogicalPlan;

#[derive(Debug)]
pub enum PhysicalPlan {
	CreateDeferredView(CreateDeferredViewNode),
	CreateDeferredWindowedViewGroup(CreateDeferredWindowedViewGroupNode),
	CreateDurableSubscription(create::durable_subscription::CreateDurableSubscriptionNode),
	CreateTransactionalView(CreateTransactionalViewNode),
	CreateNamespace(CreateNamespaceNode),
	CreateRemoteNamespace(nodes::create::CreateRemoteNamespaceNode),
	CreateTable(CreateTableNode),
	CreateQueue(CreateQueueNode),
	CreateRingBuffer(CreateRingBufferNode),
	CreateDictionary(CreateDictionaryNode),
	CreateSumType(CreateSumTypeNode),
	CreatePrimaryKey(nodes::create::CreatePrimaryKeyNode),
	CreateColumnProperty(nodes::create::CreateColumnPropertyNode),
	CreateProcedure(nodes::create::CreateProcedureNode),
	CreateEvent(nodes::create::CreateEventNode),

	CreateSeries(nodes::create::CreateSeriesNode),
	CreateSource(nodes::create::CreateSourceNode),
	CreateSink(nodes::create::CreateSinkNode),
	CreateBinding(nodes::create::CreateBindingNode),
	CreateRelationship(nodes::create::CreateRelationshipNode),
	CreateTest(nodes::create::CreateTestNode),
	RunTests(nodes::RunTestsNode),
	CreateMigration(nodes::create::CreateMigrationNode),
	Migrate(nodes::MigrateNode),
	RollbackMigration(nodes::RollbackMigrationNode),
	Dispatch(nodes::DispatchNode),

	DropNamespace(nodes::drop::DropNamespaceNode),
	DropTable(nodes::drop::DropTableNode),
	DropView(nodes::drop::DropViewNode),
	DropQueue(nodes::drop::DropQueueNode),
	DropRingBuffer(nodes::drop::DropRingBufferNode),
	DropDictionary(nodes::drop::DropDictionaryNode),
	DropSumType(nodes::drop::DropSumTypeNode),
	DropSeries(nodes::drop::DropSeriesNode),
	DropSource(nodes::drop::DropSourceNode),
	DropSink(nodes::drop::DropSinkNode),
	DropWindowedViewGroup(nodes::drop::DropWindowedViewGroupNode),
	DropDurableSubscription(nodes::drop::DropDurableSubscriptionNode),
	DropProcedure(nodes::drop::DropProcedureNode),
	DropHandler(nodes::drop::DropHandlerNode),
	DropTest(nodes::drop::DropTestNode),
	DropBinding(nodes::drop::DropBindingNode),
	DropRelationship(nodes::drop::DropRelationshipNode),

	AlterSequence(AlterSequenceNode),
	AlterTable(AlterTableNode),
	AlterRemoteNamespace(nodes::create::AlterRemoteNamespaceNode),
	AlterIdentity(nodes::security::AlterIdentityNode),

	Delete(DeleteTableNode),
	DeleteRingBuffer(DeleteRingBufferNode),
	DeleteSeries(DeleteSeriesNode),
	InsertTable(InsertTableNode),
	InsertRingBuffer(InsertRingBufferNode),
	InsertQueue(InsertQueueNode),
	InsertDictionary(InsertDictionaryNode),
	InsertSeries(InsertSeriesNode),
	Update(UpdateTableNode),
	UpdateRingBuffer(UpdateRingBufferNode),
	UpdateSeries(UpdateSeriesNode),

	Declare(DeclareNode),
	Assign(AssignNode),
	Append(AppendPhysicalNode),

	Variable(VariableNode),
	ReturningScan(nodes::ReturningScanNode),
	Returning(ReturningNode),
	Environment(EnvironmentNode),
	Scalar(nodes::ScalarNode),

	Conditional(ConditionalNode),
	Loop(LoopNode),
	While(WhileNode),
	For(ForNode),
	Break,
	Continue,

	DefineFunction(DefineFunctionNode),
	Return(ReturnNode),
	CallFunction(CallFunctionNode),

	DefineClosure(DefineClosureNode),

	Aggregate(AggregateNode),
	Assert(AssertNode),
	AssertBlock(AssertBlockNode),
	Distinct(DistinctNode),
	Changes(ChangesNode),
	Filter(FilterNode),
	Gate(GateNode),
	IndexScan(IndexScanNode),
	RowPointLookup(RowPointLookupNode),
	RowListLookup(RowListLookupNode),
	RowRangeScan(RowRangeScanNode),
	RowParameterLookup(RowParameterLookupNode),
	PartitionParameterScan(PartitionParameterScanNode),
	SeriesParameterScan(SeriesParameterScanNode),
	JoinInner(JoinInnerNode),
	JoinLeft(JoinLeftNode),
	JoinNatural(JoinNaturalNode),
	Lookup(LookupNode),
	Take(TakeNode),
	Sort(SortNode),
	Map(MapNode),
	Extend(ExtendNode),
	Patch(PatchNode),
	Apply(ApplyNode),
	InlineData(InlineDataNode),
	RemoteScan(nodes::RemoteScanNode),
	TableScan(TableScanNode),
	TableVirtualScan(TableVirtualScanNode),
	ViewScan(ViewScanNode),
	RingBufferScan(RingBufferScanNode),
	DictionaryScan(DictionaryScanNode),
	SeriesScan(SeriesScanNode),
	QueueScan(QueueScanNode),
	Generator(GeneratorNode),
	Window(WindowNode),

	CreateIdentity(nodes::security::CreateIdentityNode),
	CreateIdentityAttribute(nodes::security::CreateIdentityAttributeNode),
	CreateRole(nodes::security::CreateRoleNode),
	Grant(nodes::security::GrantNode),
	Revoke(nodes::security::RevokeNode),
	DropIdentity(nodes::security::DropIdentityNode),
	DropIdentityAttribute(nodes::security::DropIdentityAttributeNode),
	DropRole(nodes::security::DropRoleNode),
	CreateAuthentication(nodes::security::CreateAuthenticationNode),
	DropAuthentication(nodes::security::DropAuthenticationNode),
	CreatePolicy(nodes::security::CreatePolicyNode),
	AlterPolicy(nodes::security::AlterPolicyNode),
	DropPolicy(nodes::security::DropPolicyNode),
	CreateAuthenticationMethod(nodes::security::CreateAuthenticationMethodNode),
	AlterAuthenticationMethod(nodes::security::AlterAuthenticationMethodNode),
	DropAuthenticationMethod(nodes::security::DropAuthenticationMethodNode),
}

#[derive(Debug)]
pub struct CreateDeferredViewNode {
	pub namespace: Namespace,
	pub view: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Box<PhysicalPlan>,
	pub storage_kind: CompiledViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
}

#[derive(Debug)]
pub struct CreateDeferredWindowedViewGroupNode {
	pub namespace: Namespace,
	pub group: Fragment,
	pub columns: Vec<ViewColumnToCreate>,
	pub storage_kind: CompiledViewStorageKind,
	pub members: Vec<create::windowed_view_group::WindowedViewGroupMember>,
}

#[derive(Debug)]
pub struct CreateTransactionalViewNode {
	pub namespace: Namespace,
	pub view: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Box<PhysicalPlan>,
	pub storage_kind: CompiledViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
}

#[derive(Debug)]
pub struct AlterTableNode {
	pub namespace: ResolvedNamespace,
	pub table: Fragment,
	pub action: AlterTableAction,
}

#[derive(Debug)]
pub enum AlterTableAction {
	AddColumn {
		column: TableColumnToCreate,
	},
	DropColumn {
		column: Fragment,
	},
	RenameColumn {
		old_name: Fragment,
		new_name: Fragment,
	},
	DropPartition {
		values: Vec<(String, String)>,
		remove_registry: bool,
	},
}

#[derive(Debug)]
pub enum AppendPhysicalNode {
	IntoVariable {
		target: Fragment,
		source: AppendPhysicalSource,
	},
	Query {
		fragment: Fragment,
		left: Box<PhysicalPlan>,
		right: Box<PhysicalPlan>,
	},
}

#[derive(Debug)]
pub enum AppendPhysicalSource {
	Statement(Vec<PhysicalPlan>),
	Inline(InlineDataNode),
}

#[derive(Debug)]
pub struct AggregateNode {
	pub input: Box<PhysicalPlan>,
	pub by: Vec<Expression>,
	pub map: Vec<Expression>,
	pub with: AggregateWith,
}

#[derive(Debug)]
pub struct ChangesNode {
	pub input: Box<PhysicalPlan>,
	pub with: ChangesWith,
	pub fragment: Fragment,
}

#[derive(Debug)]
pub struct DistinctNode {
	pub input: Box<PhysicalPlan>,
	pub columns: Vec<ResolvedColumn>,
	pub with: DistinctWith,
}

#[derive(Debug)]
pub struct AssertNode {
	pub input: Option<Box<PhysicalPlan>>,
	pub conditions: Vec<Expression>,
	pub message: Option<String>,
}

#[derive(Debug)]
pub struct AssertBlockNode {
	pub rql: String,
	pub expect_error: bool,
	pub message: Option<String>,
}

#[derive(Debug)]
pub struct FilterNode {
	pub input: Box<PhysicalPlan>,
	pub conditions: Vec<Expression>,
}

#[derive(Debug)]
pub struct SeriesParameterScanNode {
	pub starts: Vec<SeriesBound>,
	pub ends: Vec<SeriesBound>,
	pub partition_keys: Option<Vec<PartitionKey>>,
	pub scan: Box<PhysicalPlan>,
}

#[derive(Debug)]
pub struct PartitionParameterScanNode {
	pub keys: Vec<PartitionKey>,
	pub scan: Box<PhysicalPlan>,
}

#[derive(Debug)]
pub struct RowParameterLookupNode {
	pub source: ResolvedObject,
	pub predicate: RowKeyPredicate,
	pub fallback: Box<PhysicalPlan>,
}

#[derive(Debug)]
pub struct GateNode {
	pub input: Box<PhysicalPlan>,
	pub conditions: Vec<Expression>,
}

#[derive(Debug)]
pub struct JoinInnerNode {
	pub left: Box<PhysicalPlan>,
	pub right: Box<PhysicalPlan>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct ReturningNode {
	pub post: Box<PhysicalPlan>,
	pub pre: Option<Box<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct JoinLeftNode {
	pub left: Box<PhysicalPlan>,
	pub right: Box<PhysicalPlan>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct JoinNaturalNode {
	pub left: Box<PhysicalPlan>,
	pub right: Box<PhysicalPlan>,
	pub join_type: JoinType,
	pub fragment: Fragment,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct LookupNode {
	pub left: Box<PhysicalPlan>,
	pub right: Box<PhysicalPlan>,
	pub on: Vec<Expression>,
	pub alias: Fragment,
	pub join_type: JoinType,
	pub with: LookupWith,
}

#[derive(Debug)]
pub struct TakeNode {
	pub input: Box<PhysicalPlan>,
	pub take: nodes::TakeLimit,
}

#[derive(Debug)]
pub struct SortNode {
	pub input: Box<PhysicalPlan>,
	pub by: Vec<SortKey>,
}

#[derive(Debug)]
pub struct MapNode {
	pub input: Option<Box<PhysicalPlan>>,
	pub map: Vec<Expression>,
	pub forward: Vec<SystemColumn>,
}

#[derive(Debug)]
pub struct ExtendNode {
	pub input: Option<Box<PhysicalPlan>>,
	pub extend: Vec<Expression>,
}

#[derive(Debug)]
pub struct PatchNode {
	pub input: Option<Box<PhysicalPlan>>,
	pub assignments: Vec<Expression>,
	pub forward: Vec<SystemColumn>,
}

#[derive(Debug)]
pub struct ApplyNode {
	pub input: Option<Box<PhysicalPlan>>,
	pub operator: Fragment,
	pub params: Vec<Expression>,
	pub with: ApplyWith,
}

#[derive(Debug)]
pub struct WindowNode {
	pub input: Option<Box<PhysicalPlan>>,
	pub group_by: Vec<Expression>,
	pub aggregations: Vec<Expression>,
	pub with: WindowWith,
	pub fragment: Fragment,
}

pub(crate) struct Compiler {
	pub catalog: Catalog,
}

#[instrument(name = "rql::compile::physical", level = "debug", skip(catalog, rx, logical))]
pub fn compile_physical<'a>(
	catalog: &Catalog,
	rx: &mut Transaction<'_>,
	logical: impl IntoIterator<Item = LogicalPlan<'a>>,
) -> Result<Option<PhysicalPlan>, ValueError> {
	Compiler {
		catalog: catalog.clone(),
	}
	.compile(rx, logical)
}

fn try_remote_push_down<'a>(input: &PhysicalPlan, rql_suffix: impl FnOnce() -> Option<String>) -> Option<PhysicalPlan> {
	try_remote_push_down_with_vars(input, rql_suffix, Vec::new())
}

fn try_remote_push_down_with_vars<'a>(
	input: &PhysicalPlan,
	rql_suffix: impl FnOnce() -> Option<String>,
	variables: Vec<String>,
) -> Option<PhysicalPlan> {
	if let PhysicalPlan::RemoteScan(remote) = input
		&& let Some(suffix) = rql_suffix()
	{
		let mut pushed = remote.clone();
		pushed.remote_rql = format!("{} | {}", pushed.remote_rql, suffix);
		for var in variables {
			if !pushed.variables.contains(&var) {
				pushed.variables.push(var);
			}
		}
		return Some(PhysicalPlan::RemoteScan(pushed));
	}
	None
}
