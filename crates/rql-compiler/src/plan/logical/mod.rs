// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use query::window::WindowNode;
use reifydb_catalog::catalog::Catalog;
use reifydb_model::{
	common::{IndexType, JoinType},
	interface::{
		catalog::{namespace::Namespace, property::ColumnPropertyKind},
		resolved::{column::ResolvedColumn, meta::ResolvedIndex, object::ResolvedObject},
	},
	operator_with::{AggregateWith, ApplyWith, ChangesWith, DistinctWith, JoinWith, LookupWith},
	sort::SortKey,
};
use reifydb_rql_expression::{AliasExpression, Expression};
use reifydb_rql_plan::nodes::TakeLimit;
use reifydb_rql_syntax::ast::{
	ast::AstStatement,
	identifier::{
		MaybeQualifiedColumnIdentifier, MaybeQualifiedIndexIdentifier, MaybeQualifiedSequenceIdentifier,
		MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier,
	},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{is::IsUint, number::parse::parse_primitive_uint},
};
use tracing::instrument;

use crate::plan::logical::{
	alter::{remote_namespace::AlterRemoteNamespaceNode, table::AlterTableNode},
	control::{AssignNode, ConditionalNode, DeclareNode, DefineClosureNode, ForNode, LoopNode, WhileNode},
	create::node::{
		CreateBindingNode, CreateDeferredViewNode, CreateDeferredWindowedViewGroupNode, CreateDictionaryNode,
		CreateDurableSubscriptionNode, CreateEventNode, CreateMigrationNode, CreateNamespaceNode,
		CreateProcedureNode, CreateQueueNode, CreateRelationshipNode, CreateRemoteNamespaceNode,
		CreateRingBufferNode, CreateSequenceNode, CreateSeriesNode, CreateSinkNode, CreateSourceNode,
		CreateSumTypeNode, CreateTableNode, CreateTestNode, CreateTransactionalViewNode, IndexColumn,
		MigrateNode, PrimaryKeyColumn, RollbackMigrationNode, RunTestsNode,
	},
	drop::node::{
		DropBindingNode, DropDictionaryNode, DropDurableSubscriptionNode, DropHandlerNode, DropNamespaceNode,
		DropPrimaryKeyNode, DropProcedureNode, DropQueueNode, DropRelationshipNode, DropRingBufferNode,
		DropSeriesNode, DropSinkNode, DropSourceNode, DropSumTypeNode, DropTableNode, DropTestNode,
		DropViewNode, DropWindowedViewGroupNode,
	},
	mutate::node::{
		DeleteRingBufferNode, DeleteSeriesNode, DeleteTableNode, InsertDictionaryNode, InsertQueueNode,
		InsertRingBufferNode, InsertSeriesNode, InsertTableNode, UpdateRingBufferNode, UpdateSeriesNode,
		UpdateTableNode,
	},
	returning::{ReturningNode, ReturningScanNode},
	security::{
		AlterAuthenticationMethodNode, AlterIdentityNode, AlterPolicyNode, CreateAuthenticationMethodNode,
		CreateAuthenticationNode, CreateIdentityAttributeNode, CreateIdentityNode, CreatePolicyNode,
		CreateRoleNode, DropAuthenticationMethodNode, DropAuthenticationNode, DropIdentityAttributeNode,
		DropIdentityNode, DropPolicyNode, DropRoleNode, GrantNode, RevokeNode,
	},
};

pub mod alter;
pub mod append;
pub mod authentication_method;
pub mod column_bound;
pub(crate) mod compile;
pub(crate) mod control;
pub mod create;
mod display;
pub mod drop;
pub mod function;
pub mod mutate;
pub mod operator_with;
pub mod partition_predicate;
pub mod query;
pub mod reserved;
pub mod resolver;
pub mod returning;
pub mod row_predicate;
pub mod scripting;
pub(crate) mod security;
pub mod series_predicate;
pub(crate) mod syntax;
pub mod time_domain;
pub mod tree;
pub mod union;
pub mod variable;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanTarget {
	OneShot,
	Flow,
}

pub(crate) struct Compiler {
	pub catalog: Catalog,
	pub target: Cell<PlanTarget>,
	pub remote_target: Cell<Option<Namespace>>,
}

#[instrument(name = "rql::compile::logical", level = "debug", skip(catalog, tx, ast))]
pub fn compile_logical(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	ast: AstStatement,
	target: PlanTarget,
) -> Result<Vec<LogicalPlan>, ValueError> {
	Compiler {
		catalog: catalog.clone(),
		target: Cell::new(target),
		remote_target: Cell::new(None),
	}
	.compile(ast, tx)
}

pub(crate) fn whole_number<T: IsUint + 'static>(fragment: &Fragment) -> Option<T> {
	if fragment.text().contains(['.', 'e', 'E']) {
		return None;
	}
	parse_primitive_uint(fragment.clone()).ok()
}

#[derive(Debug)]
pub enum LogicalPlan {
	CreateDeferredView(CreateDeferredViewNode),
	CreateDeferredWindowedViewGroup(CreateDeferredWindowedViewGroupNode),
	CreateDurableSubscription(CreateDurableSubscriptionNode),
	CreateTransactionalView(CreateTransactionalViewNode),
	CreateNamespace(CreateNamespaceNode),
	CreateRemoteNamespace(CreateRemoteNamespaceNode),
	CreateSequence(CreateSequenceNode),
	CreateTable(CreateTableNode),
	CreateQueue(CreateQueueNode),
	CreateRingBuffer(CreateRingBufferNode),
	CreateDictionary(CreateDictionaryNode),
	CreateSumType(CreateSumTypeNode),
	CreateIndex(CreateIndexNode),
	CreatePrimaryKey(CreatePrimaryKeyNode),
	CreateColumnProperty(CreateColumnPropertyNode),
	CreateProcedure(CreateProcedureNode),
	CreateTest(CreateTestNode),
	RunTests(RunTestsNode),
	CreateSeries(CreateSeriesNode),
	CreateEvent(CreateEventNode),
	CreateSource(CreateSourceNode),
	CreateSink(CreateSinkNode),
	CreateBinding(CreateBindingNode),
	CreateRelationship(Box<CreateRelationshipNode>),

	CreateMigration(CreateMigrationNode),
	Migrate(MigrateNode),
	RollbackMigration(RollbackMigrationNode),
	Dispatch(DispatchNode),

	DropNamespace(DropNamespaceNode),
	DropTable(DropTableNode),
	DropView(DropViewNode),
	DropQueue(DropQueueNode),
	DropRingBuffer(DropRingBufferNode),
	DropDictionary(DropDictionaryNode),
	DropSumType(DropSumTypeNode),
	DropSeries(DropSeriesNode),
	DropSource(DropSourceNode),
	DropSink(DropSinkNode),
	DropWindowedViewGroup(DropWindowedViewGroupNode),
	DropDurableSubscription(DropDurableSubscriptionNode),
	DropProcedure(DropProcedureNode),
	DropHandler(DropHandlerNode),
	DropTest(DropTestNode),
	DropBinding(DropBindingNode),
	DropRelationship(DropRelationshipNode),
	DropPrimaryKey(DropPrimaryKeyNode),

	AlterSequence(AlterSequenceNode),
	AlterTable(AlterTableNode),
	AlterRemoteNamespace(AlterRemoteNamespaceNode),
	AlterIdentity(AlterIdentityNode),

	DeleteTable(DeleteTableNode),
	DeleteRingBuffer(DeleteRingBufferNode),
	InsertTable(InsertTableNode),
	InsertRingBuffer(InsertRingBufferNode),
	InsertQueue(InsertQueueNode),
	InsertDictionary(InsertDictionaryNode),
	InsertSeries(InsertSeriesNode),
	DeleteSeries(DeleteSeriesNode),
	Update(UpdateTableNode),
	UpdateRingBuffer(UpdateRingBufferNode),
	UpdateSeries(UpdateSeriesNode),

	Declare(DeclareNode),
	Assign(AssignNode),
	Append(AppendNode),
	Union(UnionNode),

	Conditional(ConditionalNode),
	Loop(LoopNode),
	While(WhileNode),
	For(ForNode),
	Break,
	Continue,

	Aggregate(AggregateNode),
	Distinct(DistinctNode),
	Changes(ChangesNode),
	Assert(AssertNode),
	AssertBlock(AssertBlockNode),
	Filter(FilterNode),
	Gate(GateNode),
	JoinInner(JoinInnerNode),
	JoinLeft(JoinLeftNode),
	JoinNatural(JoinNaturalNode),
	Lookup(LookupNode),
	Take(TakeNode),
	Order(OrderNode),
	Map(MapNode),
	Extend(ExtendNode),
	Patch(PatchNode),
	Apply(ApplyNode),
	InlineData(InlineDataNode),
	SourceScan(ObjectScanNode),
	ReturningScan(ReturningScanNode),
	Returning(ReturningNode),
	RemoteScan(RemoteScanNode),
	Window(WindowNode),
	Generator(GeneratorNode),
	VariableSource(VariableSourceNode),
	Environment(EnvironmentNode),
	Scalar(ScalarNode),

	Pipeline(PipelineNode),

	DefineFunction(function::DefineFunctionNode),
	Return(function::ReturnNode),
	CallFunction(function::CallFunctionNode),

	DefineClosure(DefineClosureNode),

	CreateIdentity(CreateIdentityNode),
	CreateIdentityAttribute(CreateIdentityAttributeNode),
	CreateRole(CreateRoleNode),
	Grant(GrantNode),
	Revoke(RevokeNode),
	DropIdentity(DropIdentityNode),
	DropIdentityAttribute(DropIdentityAttributeNode),
	DropRole(DropRoleNode),
	CreateAuthentication(CreateAuthenticationNode),
	DropAuthentication(DropAuthenticationNode),
	CreatePolicy(CreatePolicyNode),
	AlterPolicy(AlterPolicyNode),
	DropPolicy(DropPolicyNode),
	CreateAuthenticationMethod(CreateAuthenticationMethodNode),
	AlterAuthenticationMethod(AlterAuthenticationMethodNode),
	DropAuthenticationMethod(DropAuthenticationMethodNode),
}

#[derive(Debug)]
pub struct PipelineNode {
	pub steps: Vec<LogicalPlan>,
}

#[derive(Debug)]
pub enum LetValue {
	Expression(Expression),
	Statement(Vec<LogicalPlan>),
	EmptyResultSet,
}

#[derive(Debug)]
pub enum AssignValue {
	Expression(Expression),
	Statement(Vec<LogicalPlan>),
}

#[derive(Debug)]
pub struct ElseIfBranch {
	pub condition: Expression,
	pub then_branch: Vec<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct AlterSequenceNode {
	pub sequence: MaybeQualifiedSequenceIdentifier,
	pub column: MaybeQualifiedColumnIdentifier,
	pub value: Expression,
}

#[derive(Debug)]
pub struct CreateIndexNode {
	pub index_type: IndexType,
	pub index: MaybeQualifiedIndexIdentifier,
	pub columns: Vec<IndexColumn>,
	pub filter: Vec<Expression>,
	pub map: Option<Expression>,
}

#[derive(Debug)]
pub struct AggregateNode {
	pub by: Vec<Expression>,
	pub map: Vec<Expression>,
	pub with: AggregateWith,
}

#[derive(Debug)]
pub struct ChangesNode {
	pub with: ChangesWith,
	pub fragment: Fragment,
}

#[derive(Debug)]
pub struct DistinctNode {
	pub columns: Vec<MaybeQualifiedColumnIdentifier>,
	pub with: DistinctWith,
}

#[derive(Debug)]
pub struct AssertNode {
	pub condition: Expression,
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
	pub condition: Expression,
}

#[derive(Debug)]
pub struct GateNode {
	pub condition: Expression,
}

#[derive(Debug)]
pub struct JoinInnerNode {
	pub subquery: Vec<LogicalPlan>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct JoinLeftNode {
	pub subquery: Vec<LogicalPlan>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct JoinNaturalNode {
	pub subquery: Vec<LogicalPlan>,
	pub join_type: JoinType,
	pub fragment: Fragment,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
}

#[derive(Debug)]
pub struct LookupNode {
	pub join_type: JoinType,
	pub subquery: Vec<LogicalPlan>,
	pub on: Vec<Expression>,
	pub alias: Fragment,
	pub with: LookupWith,
}

#[derive(Debug)]
pub struct TakeNode {
	pub take: TakeLimit,
}

#[derive(Debug)]
pub struct OrderNode {
	pub by: Vec<SortKey>,
}

#[derive(Debug)]
pub struct MapNode {
	pub map: Vec<Expression>,
}

#[derive(Debug)]
pub struct ExtendNode {
	pub extend: Vec<Expression>,
}

#[derive(Debug)]
pub struct PatchNode {
	pub assignments: Vec<Expression>,
}

#[derive(Debug)]
pub struct ApplyNode {
	pub operator: Fragment,
	pub params: Vec<Expression>,
	pub with: ApplyWith,
}

#[derive(Debug)]
pub struct InlineDataNode {
	pub rows: Vec<Vec<AliasExpression>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanPolicy {
	Pending,
	Applied,
	Privileged,
}

#[derive(Debug)]
pub struct ObjectScanNode {
	pub source: ResolvedObject,
	pub columns: Option<Vec<ResolvedColumn>>,
	pub index: Option<ResolvedIndex>,
	pub policy: ScanPolicy,
}

#[derive(Debug)]
pub struct RemoteScanNode {
	pub address: String,
	pub token: Option<String>,
	pub local_namespace: String,
	pub remote_name: String,
	pub from: Fragment,
}

#[derive(Debug)]
pub struct GeneratorNode {
	pub name: Fragment,
	pub expressions: Vec<Expression>,
}

#[derive(Debug)]
pub struct VariableSourceNode {
	pub name: Fragment,
}

#[derive(Debug)]
pub enum ScalarNode {
	Expression(AliasExpression),
	Variable(VariableSourceNode),
}

#[derive(Debug)]
pub struct EnvironmentNode {}

#[derive(Debug)]
pub struct AppendNode {
	pub target: Fragment,
	pub source: AppendSourcePlan,
}

#[derive(Debug)]
pub struct UnionNode {
	pub fragment: Fragment,
	pub with: Vec<LogicalPlan>,
}

#[derive(Debug)]
pub enum AppendSourcePlan {
	Statement(Vec<LogicalPlan>),
	Inline(InlineDataNode),
}

#[derive(Debug)]
pub struct CreatePrimaryKeyNode {
	pub table: MaybeQualifiedTableIdentifier,
	pub columns: Vec<PrimaryKeyColumn>,
}

#[derive(Debug)]
pub struct CreateColumnPropertyNode {
	pub column: MaybeQualifiedColumnIdentifier,
	pub properties: Vec<ColumnPropertyKind>,
}

#[derive(Debug)]
pub struct DispatchNode {
	pub on_event: MaybeQualifiedSumTypeIdentifier,
	pub variant: Fragment,
	pub fields: Vec<(Fragment, Expression)>,
}

#[derive(Debug, Clone)]
pub struct PrimaryKey {
	pub columns: Vec<PrimaryKeyColumn>,
}
