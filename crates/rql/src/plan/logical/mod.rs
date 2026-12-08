// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::plan::logical::create::node::{
	CreateDeferredViewNode, CreateDeferredWindowedViewGroupNode, CreateDictionaryNode, CreateEventNode,
	CreateMigrationNode, CreateNamespaceNode, CreateProcedureNode, CreateQueueNode, CreateRelationshipNode,
	CreateRemoteNamespaceNode, CreateRingBufferNode, CreateSequenceNode, CreateSeriesNode, CreateSinkNode,
	CreateSourceNode, CreateSumTypeNode, CreateTableNode, CreateTestNode, CreateTransactionalViewNode,
};
pub(crate) mod control;

use crate::plan::logical::{
	alter::remote_namespace::AlterRemoteNamespaceNode,
	create::node::CreateBindingNode,
	drop::node::{
		DropBindingNode, DropDictionaryNode, DropHandlerNode, DropNamespaceNode, DropProcedureNode,
		DropQueueNode, DropRelationshipNode, DropRingBufferNode, DropSeriesNode, DropSinkNode, DropSourceNode,
		DropSumTypeNode, DropTableNode, DropTestNode, DropViewNode, DropWindowedViewGroupNode,
	},
	mutate::node::{
		DeleteRingBufferNode, DeleteSeriesNode, DeleteTableNode, InsertDictionaryNode, InsertQueueNode,
		InsertRingBufferNode, InsertSeriesNode, InsertTableNode, UpdateRingBufferNode, UpdateSeriesNode,
		UpdateTableNode,
	},
	security::{
		AlterAuthenticationMethodNode, AlterIdentityNode, AlterPolicyNode, CreateAuthenticationMethodNode,
		CreateAuthenticationNode, CreateIdentityAttributeNode, CreateIdentityNode, CreatePolicyNode,
		CreateRoleNode, DropAuthenticationMethodNode, DropAuthenticationNode, DropIdentityAttributeNode,
		DropIdentityNode, DropPolicyNode, DropRoleNode, GrantNode, RevokeNode,
	},
};
pub(crate) mod compile;
pub(crate) mod security;

pub mod alter;
pub mod append;
pub mod authentication_method;
pub mod create;
pub mod drop;
pub mod function;
pub mod mutate;
pub mod operator_with;
pub mod partition_predicate;
pub mod query;
pub mod reserved;
pub mod resolver;
pub mod row_predicate;
pub mod scripting;
pub mod series_predicate;
pub mod time_domain;
pub mod tree;
pub mod variable;

use std::{
	cell::Cell,
	fmt,
	fmt::{Display, Formatter},
};

use bumpalo::{Bump, collections::Vec as BumpVec};
use query::window::WindowNode;
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	common::{IndexType, JoinType},
	expression::{AliasExpression, Expression},
	interface::{
		catalog::{namespace::Namespace, property::ColumnPropertyKind},
		resolved::{column::ResolvedColumn, meta::ResolvedIndex, object::ResolvedObject},
	},
	operator_with::{AggregateWith, ApplyWith, ChangesWith, DistinctWith, JoinWith, LookupWith},
	sort::SortKey,
};
use reifydb_rql_frontend::{
	ast::{
		ast::AstStatement,
		identifier::{
			MaybeQualifiedColumnIdentifier, MaybeQualifiedIndexIdentifier,
			MaybeQualifiedSequenceIdentifier, MaybeQualifiedSumTypeIdentifier,
			MaybeQualifiedTableIdentifier,
		},
	},
	bump::{BumpBox, BumpFragment},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::{
	nodes::TakeLimit,
	plan::logical::{
		alter::table::AlterTableNode,
		control::{AssignNode, ConditionalNode, DeclareNode, DefineClosureNode, ForNode, LoopNode, WhileNode},
		create::node::{IndexColumn, MigrateNode, PrimaryKeyColumn, RollbackMigrationNode, RunTestsNode},
	},
};

pub(crate) struct Compiler<'bump> {
	pub catalog: Catalog,
	pub bump: &'bump Bump,
	pub remote_target: Cell<Option<Namespace>>,
}

#[instrument(name = "rql::compile::logical", level = "trace", skip(bump, catalog, tx, ast))]
pub fn compile_logical<'b>(
	bump: &'b Bump,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	ast: AstStatement<'b>,
) -> Result<BumpVec<'b, LogicalPlan<'b>>, ValueError> {
	Compiler {
		catalog: catalog.clone(),
		bump,
		remote_target: Cell::new(None),
	}
	.compile(ast, tx)
}

#[derive(Debug)]
pub enum LogicalPlan<'bump> {
	CreateDeferredView(CreateDeferredViewNode<'bump>),
	CreateDeferredWindowedViewGroup(CreateDeferredWindowedViewGroupNode<'bump>),
	CreateTransactionalView(CreateTransactionalViewNode<'bump>),
	CreateNamespace(CreateNamespaceNode<'bump>),
	CreateRemoteNamespace(CreateRemoteNamespaceNode<'bump>),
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
	CreateRelationship(BumpBox<'bump, CreateRelationshipNode<'bump>>),

	CreateMigration(CreateMigrationNode),
	Migrate(MigrateNode),
	RollbackMigration(RollbackMigrationNode),
	Dispatch(DispatchNode<'bump>),

	DropNamespace(DropNamespaceNode<'bump>),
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
	DropProcedure(DropProcedureNode<'bump>),
	DropHandler(DropHandlerNode<'bump>),
	DropTest(DropTestNode<'bump>),
	DropBinding(DropBindingNode<'bump>),
	DropRelationship(DropRelationshipNode<'bump>),

	AlterSequence(AlterSequenceNode<'bump>),
	AlterTable(AlterTableNode<'bump>),
	AlterRemoteNamespace(AlterRemoteNamespaceNode<'bump>),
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
	Apply(ApplyNode<'bump>),
	InlineData(InlineDataNode),
	SourceScan(ObjectScanNode),
	RemoteScan(RemoteScanNode),
	Window(WindowNode),
	Generator(GeneratorNode<'bump>),
	VariableSource(VariableSourceNode<'bump>),
	Environment(EnvironmentNode),
	Scalar(ScalarNode<'bump>),

	Pipeline(PipelineNode<'bump>),

	DefineFunction(function::DefineFunctionNode<'bump>),
	Return(function::ReturnNode<'bump>),
	CallFunction(function::CallFunctionNode<'bump>),

	DefineClosure(DefineClosureNode<'bump>),

	CreateIdentity(CreateIdentityNode<'bump>),
	CreateIdentityAttribute(CreateIdentityAttributeNode<'bump>),
	CreateRole(CreateRoleNode<'bump>),
	Grant(GrantNode<'bump>),
	Revoke(RevokeNode<'bump>),
	DropIdentity(DropIdentityNode<'bump>),
	DropIdentityAttribute(DropIdentityAttributeNode<'bump>),
	DropRole(DropRoleNode<'bump>),
	CreateAuthentication(CreateAuthenticationNode<'bump>),
	DropAuthentication(DropAuthenticationNode<'bump>),
	CreatePolicy(CreatePolicyNode<'bump>),
	AlterPolicy(AlterPolicyNode<'bump>),
	DropPolicy(DropPolicyNode<'bump>),
	CreateAuthenticationMethod(CreateAuthenticationMethodNode<'bump>),
	AlterAuthenticationMethod(AlterAuthenticationMethodNode<'bump>),
	DropAuthenticationMethod(DropAuthenticationMethodNode<'bump>),
}

#[derive(Debug)]
pub struct PipelineNode<'bump> {
	pub steps: BumpVec<'bump, LogicalPlan<'bump>>,
}

#[derive(Debug)]
pub enum LetValue<'bump> {
	Expression(Expression),
	Statement(BumpVec<'bump, LogicalPlan<'bump>>),
	EmptyFrame,
}

impl<'bump> Display for LetValue<'bump> {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			LetValue::Expression(expr) => write!(f, "{}", expr),
			LetValue::Statement(plans) => write!(f, "Statement({} plans)", plans.len()),
			LetValue::EmptyFrame => write!(f, "EmptyFrame"),
		}
	}
}

#[derive(Debug)]
pub enum AssignValue<'bump> {
	Expression(Expression),
	Statement(BumpVec<'bump, LogicalPlan<'bump>>),
}

impl<'bump> Display for AssignValue<'bump> {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			AssignValue::Expression(expr) => write!(f, "{}", expr),
			AssignValue::Statement(plans) => write!(f, "Statement({} plans)", plans.len()),
		}
	}
}

#[derive(Debug)]
pub struct ElseIfBranch<'bump> {
	pub condition: Expression,
	pub then_branch: Vec<BumpVec<'bump, LogicalPlan<'bump>>>,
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
	pub columns: Vec<IndexColumn<'bump>>,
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
	pub subquery: BumpVec<'bump, LogicalPlan<'bump>>,
	pub on: Vec<Expression>,
	pub alias: Option<BumpFragment<'bump>>,
	pub with: JoinWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct JoinLeftNode<'bump> {
	pub subquery: BumpVec<'bump, LogicalPlan<'bump>>,
	pub on: Vec<Expression>,
	pub alias: Option<BumpFragment<'bump>>,
	pub with: JoinWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct JoinNaturalNode<'bump> {
	pub subquery: BumpVec<'bump, LogicalPlan<'bump>>,
	pub join_type: JoinType,
	pub fragment: BumpFragment<'bump>,
	pub alias: Option<BumpFragment<'bump>>,
	pub with: JoinWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct LookupNode<'bump> {
	pub join_type: JoinType,
	pub subquery: BumpVec<'bump, LogicalPlan<'bump>>,
	pub on: Vec<Expression>,
	pub alias: BumpFragment<'bump>,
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
pub struct ApplyNode<'bump> {
	pub operator: BumpFragment<'bump>,
	pub params: Vec<Expression>,
	pub with: ApplyWith,
	pub rql: String,
}

#[derive(Debug)]
pub struct InlineDataNode {
	pub rows: Vec<Vec<AliasExpression>>,
}

#[derive(Debug)]
pub struct ObjectScanNode {
	pub source: ResolvedObject,
	pub columns: Option<Vec<ResolvedColumn>>,
	pub index: Option<ResolvedIndex>,
}

#[derive(Debug)]
pub struct RemoteScanNode {
	pub address: String,
	pub token: Option<String>,
	pub local_namespace: String,
	pub remote_name: String,
}

#[derive(Debug)]
pub struct GeneratorNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub expressions: Vec<Expression>,
}

#[derive(Debug)]
pub struct VariableSourceNode<'bump> {
	pub name: BumpFragment<'bump>,
}

#[derive(Debug)]
pub enum ScalarNode<'bump> {
	Expression(AliasExpression),
	Variable(VariableSourceNode<'bump>),
}

#[derive(Debug)]
pub struct EnvironmentNode {}

#[derive(Debug)]
pub enum AppendNode<'bump> {
	IntoVariable {
		target: BumpFragment<'bump>,
		source: AppendSourcePlan<'bump>,
	},
	Query {
		fragment: BumpFragment<'bump>,
		with: BumpVec<'bump, LogicalPlan<'bump>>,
	},
}

#[derive(Debug)]
pub enum AppendSourcePlan<'bump> {
	Statement(BumpVec<'bump, LogicalPlan<'bump>>),
	Inline(InlineDataNode),
}

#[derive(Debug)]
pub struct CreatePrimaryKeyNode<'bump> {
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub columns: Vec<PrimaryKeyColumn<'bump>>,
}

#[derive(Debug)]
pub struct CreateColumnPropertyNode<'bump> {
	pub column: MaybeQualifiedColumnIdentifier<'bump>,
	pub properties: Vec<ColumnPropertyKind>,
}

#[derive(Debug)]
pub struct DispatchNode<'bump> {
	pub on_event: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub variant: BumpFragment<'bump>,
	pub fields: Vec<(BumpFragment<'bump>, Expression)>,
}

#[derive(Debug, Clone)]
pub struct PrimaryKey<'bump> {
	pub columns: Vec<PrimaryKeyColumn<'bump>>,
}
