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
pub(crate) mod interner;
pub mod mutate;

use std::marker;

use bumpalo::Bump;
use reifydb_catalog::catalog::{Catalog, table::TableColumnToCreate, view::ViewColumnToCreate};
use reifydb_core::{
	common::JoinType,
	expression::Expression,
	interface::{
		catalog::{
			namespace::Namespace,
			queue::{QueueDispatch, QueueDone, QueueRetry},
			ringbuffer::EvictionVisibility,
		},
		resolved::{ResolvedNamespace, column::ResolvedColumn, object::ResolvedObject},
	},
	operator_with::{AggregateWith, ApplyWith, ChangesWith, DistinctWith, JoinWith, LookupWith, WindowWith},
	row::Ttl,
	sort::SortKey,
};
use reifydb_rql_frontend::{ast::ast::create_view::AstViewStorageKind, bump::BumpBox};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{duration::Duration, system_columns::SystemColumn},
};
use tracing::instrument;

use crate::{
	nodes,
	nodes::{
		DictionaryScanNode, EnvironmentNode, GeneratorNode, IndexScanNode, InlineDataNode, PartitionKey,
		QueueScanNode, RingBufferScanNode, RowKeyPredicate, RowListLookupNode, RowPointLookupNode,
		RowRangeScanNode, SeriesBound, SeriesScanNode, TableScanNode, TableVirtualScanNode, VariableNode,
		ViewScanNode,
		create::{
			AlterSequenceNode, CreateDictionaryNode, CreateNamespaceNode, CreateQueueNode,
			CreateRingBufferNode, CreateSumTypeNode, CreateTableNode,
		},
	},
	plan::{logical::LogicalPlan, physical::interner::FragmentInterner},
};

#[derive(Debug)]
pub enum PhysicalPlan<'bump> {
	CreateDeferredView(CreateDeferredViewNode<'bump>),
	CreateDeferredWindowedViewGroup(CreateDeferredWindowedViewGroupNode<'bump>),
	CreateDurableSubscription(CreateDurableSubscriptionNode<'bump>),
	CreateTransactionalView(CreateTransactionalViewNode<'bump>),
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
	AlterTable(AlterTableNode<'bump>),
	AlterRemoteNamespace(nodes::create::AlterRemoteNamespaceNode),
	AlterIdentity(nodes::security::AlterIdentityNode),

	Delete(DeleteTableNode<'bump>),
	DeleteRingBuffer(DeleteRingBufferNode<'bump>),
	DeleteSeries(DeleteSeriesNode<'bump>),
	InsertTable(InsertTableNode<'bump>),
	InsertRingBuffer(InsertRingBufferNode<'bump>),
	InsertQueue(InsertQueueNode<'bump>),
	InsertDictionary(InsertDictionaryNode<'bump>),
	InsertSeries(InsertSeriesNode<'bump>),
	Update(UpdateTableNode<'bump>),
	UpdateRingBuffer(UpdateRingBufferNode<'bump>),
	UpdateSeries(UpdateSeriesNode<'bump>),

	Declare(DeclareNode<'bump>),
	Assign(AssignNode<'bump>),
	Append(AppendPhysicalNode<'bump>),

	Variable(VariableNode),
	Environment(EnvironmentNode),
	Scalar(nodes::ScalarNode),

	Conditional(ConditionalNode<'bump>),
	Loop(LoopNode<'bump>),
	While(WhileNode<'bump>),
	For(ForNode<'bump>),
	Break,
	Continue,

	DefineFunction(DefineFunctionNode<'bump>),
	Return(ReturnNode<'bump>),
	CallFunction(CallFunctionNode),

	DefineClosure(DefineClosureNode<'bump>),

	Aggregate(AggregateNode<'bump>),
	Assert(AssertNode<'bump>),
	AssertBlock(AssertBlockNode),
	Distinct(DistinctNode<'bump>),
	Changes(ChangesNode<'bump>),
	Filter(FilterNode<'bump>),
	Gate(GateNode<'bump>),
	IndexScan(IndexScanNode),
	RowPointLookup(RowPointLookupNode),
	RowListLookup(RowListLookupNode),
	RowRangeScan(RowRangeScanNode),
	RowParameterLookup(RowParameterLookupNode<'bump>),
	PartitionParameterScan(PartitionParameterScanNode<'bump>),
	SeriesParameterScan(SeriesParameterScanNode<'bump>),
	JoinInner(JoinInnerNode<'bump>),
	JoinLeft(JoinLeftNode<'bump>),
	JoinNatural(JoinNaturalNode<'bump>),
	Lookup(LookupNode<'bump>),
	Take(TakeNode<'bump>),
	Sort(SortNode<'bump>),
	Map(MapNode<'bump>),
	Extend(ExtendNode<'bump>),
	Patch(PatchNode<'bump>),
	Apply(ApplyNode<'bump>),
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
	Window(WindowNode<'bump>),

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
pub struct CreateDeferredViewNode<'bump> {
	pub namespace: Namespace,
	pub view: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub storage_kind: AstViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
}

#[derive(Debug)]
pub struct CreateDurableSubscriptionNode<'bump> {
	pub namespace: Namespace,
	pub subscription: Fragment,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub partition_by: Vec<String>,
	pub dispatch: QueueDispatch,
	pub done: QueueDone,
	pub retry: QueueRetry,
}

#[derive(Debug)]
pub struct CreateDeferredWindowedViewGroupNode<'bump> {
	pub namespace: Namespace,
	pub group: Fragment,
	pub columns: Vec<ViewColumnToCreate>,
	pub storage_kind: AstViewStorageKind,
	pub members: Vec<WindowedViewGroupMember<'bump>>,
}

#[derive(Debug)]
pub struct WindowedViewGroupMember<'bump> {
	pub namespace: Option<Namespace>,
	pub view: Fragment,
	pub duration: Duration,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
	pub ttl_eviction: EvictionVisibility,
	pub as_clause: BumpBox<'bump, PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct CreateTransactionalViewNode<'bump> {
	pub namespace: Namespace,
	pub view: Fragment,
	pub if_not_exists: bool,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub storage_kind: AstViewStorageKind,
	pub ttl: Option<Ttl>,
	pub persistent: bool,
}

#[derive(Debug)]
pub struct AlterTableNode<'bump> {
	pub namespace: ResolvedNamespace,
	pub table: Fragment,
	pub action: AlterTableAction,
	pub _phantom: marker::PhantomData<&'bump ()>,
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
pub enum AppendPhysicalNode<'bump> {
	IntoVariable {
		target: Fragment,
		source: AppendPhysicalSource<'bump>,
	},
	Query {
		fragment: Fragment,
		left: BumpBox<'bump, PhysicalPlan<'bump>>,
		right: BumpBox<'bump, PhysicalPlan<'bump>>,
	},
}

#[derive(Debug)]
pub enum AppendPhysicalSource<'bump> {
	Statement(Vec<PhysicalPlan<'bump>>),
	Inline(InlineDataNode),
}

#[derive(Debug)]
pub struct AggregateNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub by: Vec<Expression>,
	pub map: Vec<Expression>,
	pub with: AggregateWith,
}

#[derive(Debug)]
pub struct ChangesNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub with: ChangesWith,
	pub fragment: Fragment,
}

#[derive(Debug)]
pub struct DistinctNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub columns: Vec<ResolvedColumn>,
	pub with: DistinctWith,
}

#[derive(Debug)]
pub struct AssertNode<'bump> {
	pub input: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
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
pub struct FilterNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub conditions: Vec<Expression>,
}

#[derive(Debug)]
pub struct SeriesParameterScanNode<'bump> {
	pub starts: Vec<SeriesBound>,
	pub ends: Vec<SeriesBound>,
	pub partition_keys: Option<Vec<PartitionKey>>,
	pub scan: BumpBox<'bump, PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct PartitionParameterScanNode<'bump> {
	pub keys: Vec<PartitionKey>,
	pub scan: BumpBox<'bump, PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct RowParameterLookupNode<'bump> {
	pub source: ResolvedObject,
	pub predicate: RowKeyPredicate,
	pub fallback: BumpBox<'bump, PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct GateNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub conditions: Vec<Expression>,
}

#[derive(Debug)]
pub struct JoinInnerNode<'bump> {
	pub left: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub right: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct JoinLeftNode<'bump> {
	pub left: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub right: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct JoinNaturalNode<'bump> {
	pub left: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub right: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub join_type: JoinType,
	pub fragment: Fragment,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct LookupNode<'bump> {
	pub left: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub right: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub on: Vec<Expression>,
	pub alias: Fragment,
	pub join_type: JoinType,
	pub with: LookupWith,
}

#[derive(Debug)]
pub struct TakeNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub take: nodes::TakeLimit,
}

#[derive(Debug)]
pub struct SortNode<'bump> {
	pub input: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub by: Vec<SortKey>,
}

#[derive(Debug)]
pub struct MapNode<'bump> {
	pub input: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
	pub map: Vec<Expression>,
	pub forward: Vec<SystemColumn>,
}

#[derive(Debug)]
pub struct ExtendNode<'bump> {
	pub input: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
	pub extend: Vec<Expression>,
}

#[derive(Debug)]
pub struct PatchNode<'bump> {
	pub input: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
	pub assignments: Vec<Expression>,
	pub forward: Vec<SystemColumn>,
}

#[derive(Debug)]
pub struct ApplyNode<'bump> {
	pub input: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
	pub operator: Fragment,
	pub params: Vec<Expression>,
	pub with: ApplyWith,
}

#[derive(Debug)]
pub struct WindowNode<'bump> {
	pub input: Option<BumpBox<'bump, PhysicalPlan<'bump>>>,
	pub group_by: Vec<Expression>,
	pub aggregations: Vec<Expression>,
	pub with: WindowWith,
	pub fragment: Fragment,
}

pub(crate) struct Compiler<'bump> {
	pub catalog: Catalog,
	pub interner: FragmentInterner,
	pub bump: &'bump Bump,
}

#[instrument(name = "rql::compile::physical", level = "trace", skip(bump, catalog, rx, logical))]
pub fn compile_physical<'b>(
	bump: &'b Bump,
	catalog: &Catalog,
	rx: &mut Transaction<'_>,
	logical: impl IntoIterator<Item = LogicalPlan<'b>>,
) -> Result<Option<PhysicalPlan<'b>>, ValueError> {
	Compiler {
		catalog: catalog.clone(),
		interner: FragmentInterner::new(),
		bump,
	}
	.compile(rx, logical)
}

fn try_remote_push_down<'a>(
	input: &PhysicalPlan<'a>,
	rql_suffix: impl FnOnce() -> Option<String>,
) -> Option<PhysicalPlan<'a>> {
	try_remote_push_down_with_vars(input, rql_suffix, Vec::new())
}

fn try_remote_push_down_with_vars<'a>(
	input: &PhysicalPlan<'a>,
	rql_suffix: impl FnOnce() -> Option<String>,
	variables: Vec<String>,
) -> Option<PhysicalPlan<'a>> {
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
