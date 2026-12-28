// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::{
	fragment::Fragment,
	value::{Value, constraint::TypeConstraint, value_type::type_spec::TypeSpec},
};

use crate::{
	nodes::{
		self, DispatchNode, FunctionParameter, MigrateNode, RollbackMigrationNode, ScalarNode,
		create::{
			AlterSequenceNode, CreateColumnPropertyNode, CreateDeferredViewNode,
			CreateDeferredWindowedViewGroupNode, CreateDictionaryNode, CreateDurableSubscriptionNode,
			CreateEventNode, CreateMigrationNode, CreateNamespaceNode, CreatePrimaryKeyNode,
			CreateProcedureNode, CreateQueueNode, CreateRemoteNamespaceNode, CreateRingBufferNode,
			CreateSeriesNode, CreateSumTypeNode, CreateTableNode, CreateTestNode,
			CreateTransactionalViewNode,
		},
		mutate::{
			DeleteRingBufferNode, DeleteSeriesNode, DeleteTableNode, InsertDictionaryNode, InsertQueueNode,
			InsertRingBufferNode, InsertSeriesNode, InsertTableNode, UpdateRingBufferNode,
			UpdateSeriesNode, UpdateTableNode,
		},
	},
	query::QueryPlan,
};

pub type Addr = usize;

#[derive(Debug, Clone)]
pub struct CompiledFunction {
	pub name: Fragment,

	pub parameters: Vec<FunctionParameter>,

	pub return_type: Option<TypeConstraint>,

	pub body: Arc<[Instruction]>,

	pub calls: Arc<[Fragment]>,
}

#[derive(Debug, Clone)]
pub struct CompiledClosure {
	pub parameters: Vec<FunctionParameter>,

	pub body: Arc<[Instruction]>,

	pub captures: Vec<Fragment>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ScopeType {
	Conditional,

	Loop,
}

#[derive(Debug, Clone)]
pub enum Instruction {
	PushConst(Value),
	PushNone,
	PushLifted {
		index: u32,
		negated: bool,
	},
	Pop,
	Dup,

	LoadVar(Fragment),
	StoreVar(Fragment),
	DeclareVar(Fragment),

	FieldAccess {
		object: Fragment,
		field: Fragment,
	},

	Add,
	Sub,
	Mul,
	Div,
	Rem,

	Negate,
	LogicNot,

	CmpEq,
	CmpNe,
	CmpLt,
	CmpLe,
	CmpGt,
	CmpGe,

	LogicAnd,
	LogicOr,
	LogicXor,

	Between,
	InList {
		count: u16,
		negated: bool,
	},
	MakeList {
		count: usize,
	},
	MakeRecord {
		fields: Vec<String>,
	},
	Cast(TypeSpec),

	Jump(Addr),
	JumpIfFalsePop(Addr),
	JumpIfTruePop(Addr),
	SkipRight {
		on: bool,
		addr: Addr,
	},
	EnterScope(ScopeType),
	ExitScope,
	Break {
		exit_scopes: usize,
		addr: Addr,
	},
	Continue {
		exit_scopes: usize,
		addr: Addr,
	},

	ForInit {
		variable_name: Fragment,
	},
	ForNext {
		variable_name: Fragment,
		addr: Addr,
	},

	DefineFunction(CompiledFunction),
	Call {
		name: Fragment,
		arity: u8,
		is_procedure_call: bool,
		type_arguments: Vec<(usize, Fragment)>,
	},
	ReturnValue,
	ReturnVoid,

	DefineClosure(CompiledClosure),

	Query(QueryPlan),
	EvalScalar(ScalarNode),

	CreateNamespace(CreateNamespaceNode),
	CreateRemoteNamespace(CreateRemoteNamespaceNode),
	CreateTable(CreateTableNode),
	CreateQueue(CreateQueueNode),
	CreateRingBuffer(CreateRingBufferNode),
	CreateDeferredView(CreateDeferredViewNode),
	CreateDeferredWindowedViewGroup(CreateDeferredWindowedViewGroupNode),
	CreateDurableSubscription(CreateDurableSubscriptionNode),
	CreateTransactionalView(CreateTransactionalViewNode),
	CreateDictionary(CreateDictionaryNode),
	CreateSumType(CreateSumTypeNode),
	CreatePrimaryKey(CreatePrimaryKeyNode),
	CreateColumnProperty(CreateColumnPropertyNode),
	CreateProcedure(CreateProcedureNode),
	CreateSeries(CreateSeriesNode),
	CreateEvent(CreateEventNode),
	CreateSource(nodes::create::CreateSourceNode),
	CreateSink(nodes::create::CreateSinkNode),
	CreateBinding(nodes::create::CreateBindingNode),
	CreateRelationship(nodes::create::CreateRelationshipNode),
	CreateTest(CreateTestNode),
	AssertBlock(nodes::AssertBlockNode),

	CreateMigration(CreateMigrationNode),
	Migrate(MigrateNode),
	RollbackMigration(RollbackMigrationNode),
	Dispatch(DispatchNode),
	AlterSequence(AlterSequenceNode),
	AlterTable(nodes::create::AlterTableNode),
	AlterRemoteNamespace(nodes::create::AlterRemoteNamespaceNode),
	AlterIdentity(nodes::security::AlterIdentityNode),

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
	DropPrimaryKey(nodes::drop::DropPrimaryKeyNode),

	CreateIdentity(nodes::security::CreateIdentityNode),
	CreateIdentityAttribute(nodes::security::CreateIdentityAttributeNode),
	CreateRole(nodes::security::CreateRoleNode),
	CreateAuthentication(nodes::security::CreateAuthenticationNode),
	Grant(nodes::security::GrantNode),
	Revoke(nodes::security::RevokeNode),
	DropIdentity(nodes::security::DropIdentityNode),
	DropIdentityAttribute(nodes::security::DropIdentityAttributeNode),
	DropRole(nodes::security::DropRoleNode),
	DropAuthentication(nodes::security::DropAuthenticationNode),
	CreatePolicy(nodes::security::CreatePolicyNode),
	AlterPolicy(nodes::security::AlterPolicyNode),
	DropPolicy(nodes::security::DropPolicyNode),
	CreateAuthenticationMethod(nodes::security::CreateAuthenticationMethodNode),
	AlterAuthenticationMethod(nodes::security::AlterAuthenticationMethodNode),
	DropAuthenticationMethod(nodes::security::DropAuthenticationMethodNode),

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

	Append {
		target: Fragment,
	},

	Emit {
		column: String,
	},

	Nop,
	Halt,
}
