// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use query::window::WindowNode;
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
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
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::{
	plan::logical::{
		alter::{remote_namespace::AlterRemoteNamespaceNode, table::AlterTableNode},
		control::{AssignNode, ConditionalNode, DeclareNode, DefineClosureNode, ForNode, LoopNode, WhileNode},
		create::node::{
			CreateBindingNode, CreateDeferredViewNode, CreateDeferredWindowedViewGroupNode,
			CreateDictionaryNode, CreateDurableSubscriptionNode, CreateEventNode, CreateMigrationNode,
			CreateNamespaceNode, CreateProcedureNode, CreateQueueNode, CreateRelationshipNode,
			CreateRemoteNamespaceNode, CreateRingBufferNode, CreateSequenceNode, CreateSeriesNode,
			CreateSinkNode, CreateSourceNode, CreateSumTypeNode, CreateTableNode, CreateTestNode,
			CreateTransactionalViewNode, IndexColumn, MigrateNode, PrimaryKeyColumn, RollbackMigrationNode,
			RunTestsNode,
		},
		drop::node::{
			DropBindingNode, DropDictionaryNode, DropDurableSubscriptionNode, DropHandlerNode,
			DropNamespaceNode, DropProcedureNode, DropQueueNode, DropRelationshipNode, DropRingBufferNode,
			DropSeriesNode, DropSinkNode, DropSourceNode, DropSumTypeNode, DropTableNode, DropTestNode,
			DropViewNode, DropWindowedViewGroupNode,
		},
		mutate::node::{
			DeleteRingBufferNode, DeleteSeriesNode, DeleteTableNode, InsertDictionaryNode, InsertQueueNode,
			InsertRingBufferNode, InsertSeriesNode, InsertTableNode, UpdateRingBufferNode,
			UpdateSeriesNode, UpdateTableNode,
		},
		returning::{ReturningNode, ReturningScanNode},
		security::{
			AlterAuthenticationMethodNode, AlterIdentityNode, AlterPolicyNode,
			CreateAuthenticationMethodNode, CreateAuthenticationNode, CreateIdentityAttributeNode,
			CreateIdentityNode, CreatePolicyNode, CreateRoleNode, DropAuthenticationMethodNode,
			DropAuthenticationNode, DropIdentityAttributeNode, DropIdentityNode, DropPolicyNode,
			DropRoleNode, GrantNode, RevokeNode,
		},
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
pub mod variable;

pub(crate) struct Compiler {
	pub catalog: Catalog,
	pub remote_target: Cell<Option<Namespace>>,
}

#[instrument(name = "rql::compile::logical", level = "debug", skip(catalog, tx, ast))]
pub fn compile_logical<'a>(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	ast: AstStatement<'a>,
) -> Result<Vec<LogicalPlan<'a>>, ValueError> {
	Compiler {
		catalog: catalog.clone(),
		remote_target: Cell::new(None),
	}
	.compile(ast, tx)
}

#[derive(Debug)]
pub enum LogicalPlan<'bump> {
	CreateDeferredView(CreateDeferredViewNode<'bump>),
	CreateDeferredWindowedViewGroup(CreateDeferredWindowedViewGroupNode<'bump>),
	CreateDurableSubscription(CreateDurableSubscriptionNode<'bump>),
	CreateTransactionalView(CreateTransactionalViewNode<'bump>),
	CreateNamespace(CreateNamespaceNode),
	CreateRemoteNamespace(CreateRemoteNamespaceNode),
	CreateSequence(CreateSequenceNode<'bump>),
	CreateTable(CreateTableNode<'bump>),
	CreateQueue(CreateQueueNode<'bump>),
	CreateRingBuffer(CreateRingBufferNode<'bump>),
	CreateDictionary(CreateDictionaryNode<'bump>),
	CreateSumType(CreateSumTypeNode<'bump>),
	CreateIndex(CreateIndexNode<'bump>),
	CreatePrimaryKey(CreatePrimaryKeyNode<'bump>),
	CreateColumnProperty(CreateColumnPropertyNode<'bump>),
	CreateProcedure(CreateProcedureNode<'bump>),
	CreateTest(CreateTestNode<'bump>),
	RunTests(RunTestsNode<'bump>),
	CreateSeries(CreateSeriesNode<'bump>),
	CreateEvent(CreateEventNode<'bump>),
	CreateSource(CreateSourceNode<'bump>),
	CreateSink(CreateSinkNode<'bump>),
	CreateBinding(CreateBindingNode<'bump>),
	CreateRelationship(Box<CreateRelationshipNode<'bump>>),

	CreateMigration(CreateMigrationNode),
	Migrate(MigrateNode),
	RollbackMigration(RollbackMigrationNode),
	Dispatch(DispatchNode<'bump>),

	DropNamespace(DropNamespaceNode),
	DropTable(DropTableNode<'bump>),
	DropView(DropViewNode<'bump>),
	DropQueue(DropQueueNode<'bump>),
	DropRingBuffer(DropRingBufferNode<'bump>),
	DropDictionary(DropDictionaryNode<'bump>),
	DropSumType(DropSumTypeNode<'bump>),
	DropSeries(DropSeriesNode<'bump>),
	DropSource(DropSourceNode<'bump>),
	DropSink(DropSinkNode<'bump>),
	DropWindowedViewGroup(DropWindowedViewGroupNode<'bump>),
	DropDurableSubscription(DropDurableSubscriptionNode<'bump>),
	DropProcedure(DropProcedureNode<'bump>),
	DropHandler(DropHandlerNode<'bump>),
	DropTest(DropTestNode<'bump>),
	DropBinding(DropBindingNode<'bump>),
	DropRelationship(DropRelationshipNode<'bump>),

	AlterSequence(AlterSequenceNode<'bump>),
	AlterTable(AlterTableNode<'bump>),
	AlterRemoteNamespace(AlterRemoteNamespaceNode),
	AlterIdentity(AlterIdentityNode<'bump>),

	DeleteTable(DeleteTableNode<'bump>),
	DeleteRingBuffer(DeleteRingBufferNode<'bump>),
	InsertTable(InsertTableNode<'bump>),
	InsertRingBuffer(InsertRingBufferNode<'bump>),
	InsertQueue(InsertQueueNode<'bump>),
	InsertDictionary(InsertDictionaryNode<'bump>),
	InsertSeries(InsertSeriesNode<'bump>),
	DeleteSeries(DeleteSeriesNode<'bump>),
	Update(UpdateTableNode<'bump>),
	UpdateRingBuffer(UpdateRingBufferNode<'bump>),
	UpdateSeries(UpdateSeriesNode<'bump>),

	Declare(DeclareNode<'bump>),
	Assign(AssignNode<'bump>),
	Append(AppendNode<'bump>),

	Conditional(ConditionalNode<'bump>),
	Loop(LoopNode<'bump>),
	While(WhileNode<'bump>),
	For(ForNode<'bump>),
	Break,
	Continue,

	Aggregate(AggregateNode),
	Distinct(DistinctNode<'bump>),
	Changes(ChangesNode),
	Assert(AssertNode),
	AssertBlock(AssertBlockNode),
	Filter(FilterNode),
	Gate(GateNode),
	JoinInner(JoinInnerNode<'bump>),
	JoinLeft(JoinLeftNode<'bump>),
	JoinNatural(JoinNaturalNode<'bump>),
	Lookup(LookupNode<'bump>),
	Take(TakeNode),
	Order(OrderNode),
	Map(MapNode),
	Extend(ExtendNode),
	Patch(PatchNode),
	Apply(ApplyNode),
	InlineData(InlineDataNode),
	SourceScan(ObjectScanNode),
	ReturningScan(ReturningScanNode),
	Returning(ReturningNode<'bump>),
	RemoteScan(RemoteScanNode),
	Window(WindowNode),
	Generator(GeneratorNode),
	VariableSource(VariableSourceNode),
	Environment(EnvironmentNode),
	Scalar(ScalarNode),

	Pipeline(PipelineNode<'bump>),

	DefineFunction(function::DefineFunctionNode<'bump>),
	Return(function::ReturnNode<'bump>),
	CallFunction(function::CallFunctionNode),

	DefineClosure(DefineClosureNode<'bump>),

	CreateIdentity(CreateIdentityNode<'bump>),
	CreateIdentityAttribute(CreateIdentityAttributeNode<'bump>),
	CreateRole(CreateRoleNode),
	Grant(GrantNode),
	Revoke(RevokeNode),
	DropIdentity(DropIdentityNode),
	DropIdentityAttribute(DropIdentityAttributeNode),
	DropRole(DropRoleNode),
	CreateAuthentication(CreateAuthenticationNode<'bump>),
	DropAuthentication(DropAuthenticationNode),
	CreatePolicy(CreatePolicyNode<'bump>),
	AlterPolicy(AlterPolicyNode),
	DropPolicy(DropPolicyNode),
	CreateAuthenticationMethod(CreateAuthenticationMethodNode),
	AlterAuthenticationMethod(AlterAuthenticationMethodNode),
	DropAuthenticationMethod(DropAuthenticationMethodNode),
}

#[derive(Debug)]
pub struct PipelineNode<'bump> {
	pub steps: Vec<LogicalPlan<'bump>>,
}

#[derive(Debug)]
pub enum LetValue<'bump> {
	Expression(Expression),
	Statement(Vec<LogicalPlan<'bump>>),
	EmptyFrame,
}

#[derive(Debug)]
pub enum AssignValue<'bump> {
	Expression(Expression),
	Statement(Vec<LogicalPlan<'bump>>),
}

#[derive(Debug)]
pub struct ElseIfBranch<'bump> {
	pub condition: Expression,
	pub then_branch: Vec<Vec<LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct AlterSequenceNode<'bump> {
	pub sequence: MaybeQualifiedSequenceIdentifier<'bump>,
	pub column: MaybeQualifiedColumnIdentifier<'bump>,
	pub value: Expression,
}

#[derive(Debug)]
pub struct CreateIndexNode<'bump> {
	pub index_type: IndexType,
	pub index: MaybeQualifiedIndexIdentifier<'bump>,
	pub columns: Vec<IndexColumn>,
	pub filter: Vec<Expression>,
	pub map: Option<Expression>,
}

#[derive(Debug)]
pub struct AggregateNode {
	pub by: Vec<Expression>,
	pub map: Vec<Expression>,
	pub with: AggregateWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct ChangesNode {
	pub with: ChangesWith,
	pub fragment: Fragment,
}

#[derive(Debug)]
pub struct DistinctNode<'bump> {
	pub columns: Vec<MaybeQualifiedColumnIdentifier<'bump>>,
	pub with: DistinctWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct AssertNode {
	pub condition: Expression,
	pub message: Option<String>,
	pub rql: String,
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
	pub rql: String,
}

#[derive(Debug)]
pub struct GateNode {
	pub condition: Expression,
	pub rql: String,
}

#[derive(Debug)]
pub struct JoinInnerNode<'bump> {
	pub subquery: Vec<LogicalPlan<'bump>>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct JoinLeftNode<'bump> {
	pub subquery: Vec<LogicalPlan<'bump>>,
	pub on: Vec<Expression>,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct JoinNaturalNode<'bump> {
	pub subquery: Vec<LogicalPlan<'bump>>,
	pub join_type: JoinType,
	pub fragment: Fragment,
	pub alias: Option<Fragment>,
	pub with: JoinWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct LookupNode<'bump> {
	pub join_type: JoinType,
	pub subquery: Vec<LogicalPlan<'bump>>,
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
	pub rql: String,
}

#[derive(Debug)]
pub struct MapNode {
	pub map: Vec<Expression>,
	pub rql: String,
}

#[derive(Debug)]
pub struct ExtendNode {
	pub extend: Vec<Expression>,
	pub rql: String,
}

#[derive(Debug)]
pub struct PatchNode {
	pub assignments: Vec<Expression>,
	pub rql: String,
}

#[derive(Debug)]
pub struct ApplyNode {
	pub operator: Fragment,
	pub params: Vec<Expression>,
	pub with: ApplyWith,
	pub rql: String,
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
pub enum AppendNode<'bump> {
	IntoVariable {
		target: Fragment,
		source: AppendSourcePlan<'bump>,
	},
	Query {
		fragment: Fragment,
		with: Vec<LogicalPlan<'bump>>,
	},
}

#[derive(Debug)]
pub enum AppendSourcePlan<'bump> {
	Statement(Vec<LogicalPlan<'bump>>),
	Inline(InlineDataNode),
}

#[derive(Debug)]
pub struct CreatePrimaryKeyNode<'bump> {
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub columns: Vec<PrimaryKeyColumn>,
}

#[derive(Debug)]
pub struct CreateColumnPropertyNode<'bump> {
	pub column: MaybeQualifiedColumnIdentifier<'bump>,
	pub properties: Vec<ColumnPropertyKind>,
}

#[derive(Debug)]
pub struct DispatchNode<'bump> {
	pub on_event: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub variant: Fragment,
	pub fields: Vec<(Fragment, Expression)>,
}

#[derive(Debug, Clone)]
pub struct PrimaryKey {
	pub columns: Vec<PrimaryKeyColumn>,
}
