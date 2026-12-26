// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod alter;
pub mod column;
pub mod control;
pub mod create;
pub mod create_object;
pub mod create_view;
pub mod dml;
pub mod drop;
pub mod expression;
pub mod handler;
pub mod identity;
pub mod query;
pub mod token;

use std::ops::Index;

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{
		alter::AstAlter,
		column::AstType,
		control::{
			AstAssign, AstBlock, AstBreak, AstContinue, AstDefFunction, AstFor, AstIf, AstLet, AstLoop,
			AstReturn, AstStatementExpression, AstWhile,
		},
		create::AstCreate,
		create_object::AstRunTests,
		create_view::AstSubQuery,
		dml::{AstAppend, AstDelete, AstInsert, AstUpdate},
		drop::AstDrop,
		expression::{
			AstBetween, AstClosure, AstEnvironment, AstIdentity, AstInfix, AstMatch, AstPrefix, AstRequire,
			AstRownum, AstSystemColumn, AstTuple, AstVariable, AstWildcard,
		},
		handler::{AstDispatch, AstMigrate, AstRollbackMigration},
		identity::{AstGrant, AstRevoke},
		query::{
			AstAggregate, AstAssert, AstChanges, AstDescribe, AstDistinct, AstExtend, AstFilter, AstFrom,
			AstGate, AstGenerator, AstJoin, AstList, AstLiteral, AstLookup, AstMap, AstOperatorWith,
			AstPatch, AstSkip, AstSort, AstTake, AstWindow,
		},
	},
	identifier::{MaybeQualifiedFunctionIdentifier, UnqualifiedIdentifier},
};

#[derive(Debug, PartialEq)]
pub struct AstStatement {
	pub nodes: Vec<Ast>,
	pub has_pipes: bool,
	pub is_output: bool,
	pub rql: Fragment,
}

impl AstStatement {
	pub fn is_empty(&self) -> bool {
		self.nodes.is_empty()
	}

	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn contains_ddl(&self) -> bool {
		self.nodes.iter().any(|node| node.is_ddl())
	}
}

impl Index<usize> for AstStatement {
	type Output = Ast;

	fn index(&self, index: usize) -> &Self::Output {
		self.nodes.index(index)
	}
}

impl IntoIterator for AstStatement {
	type Item = Ast;
	type IntoIter = std::vec::IntoIter<Self::Item>;

	fn into_iter(self) -> Self::IntoIter {
		self.nodes.into_iter()
	}
}

#[derive(Debug, Default, PartialEq)]
pub enum Ast {
	Aggregate(AstAggregate),
	Append(AstAppend),
	Assert(AstAssert),
	Apply(AstApply),
	Between(AstBetween),
	Block(AstBlock),
	Break(AstBreak),
	Call(AstCall),
	CallFunction(AstCallFunction),
	Cast(AstCast),
	Continue(AstContinue),
	Create(Box<AstCreate>),
	Alter(Box<AstAlter>),
	Drop(AstDrop),
	Describe(AstDescribe),
	Distinct(AstDistinct),
	Changes(AstChanges),
	Filter(AstFilter),
	Gate(AstGate),
	For(AstFor),
	From(AstFrom),
	Identifier(UnqualifiedIdentifier),
	If(AstIf),
	Infix(AstInfix),
	Inline(AstInline),
	Assign(AstAssign),
	Let(AstLet),
	Loop(AstLoop),
	Delete(AstDelete),
	Insert(AstInsert),
	Update(AstUpdate),
	Join(Box<AstJoin>),
	Lookup(Box<AstLookup>),
	Take(AstTake),
	Skip(AstSkip),
	List(AstList),
	Literal(AstLiteral),
	#[default]
	Nop,
	Variable(AstVariable),
	Environment(AstEnvironment),
	Sort(AstSort),
	SubQuery(AstSubQuery),
	Prefix(AstPrefix),
	Map(AstMap),
	Generator(AstGenerator),
	Extend(AstExtend),
	Patch(AstPatch),
	Tuple(AstTuple),
	While(AstWhile),
	Wildcard(AstWildcard),
	Window(AstWindow),
	StatementExpression(AstStatementExpression),
	Rownum(AstRownum),
	SystemColumn(AstSystemColumn),
	DefFunction(AstDefFunction),
	Return(AstReturn),
	Match(AstMatch),
	Closure(AstClosure),
	Dispatch(AstDispatch),
	Grant(AstGrant),
	Revoke(AstRevoke),
	Identity(AstIdentity),
	Require(AstRequire),
	Migrate(AstMigrate),
	RollbackMigration(AstRollbackMigration),
	RunTests(AstRunTests),
}

impl Ast {
	pub fn token(&self) -> &Fragment {
		match self {
			Ast::Inline(node) => &node.token,
			Ast::Append(node) => node.token(),
			Ast::Assert(node) => &node.token,
			Ast::Apply(node) => &node.token,
			Ast::Between(node) => &node.token,
			Ast::Block(node) => &node.token,
			Ast::Break(node) => &node.token,
			Ast::Call(node) => &node.token,
			Ast::CallFunction(node) => &node.token,
			Ast::Cast(node) => &node.token,
			Ast::Continue(node) => &node.token,
			Ast::Create(node) => node.token(),
			Ast::Alter(node) => node.token(),
			Ast::Drop(node) => node.token(),
			Ast::Describe(node) => match node {
				AstDescribe::Query {
					token,
					..
				} => token,
			},
			Ast::Distinct(node) => &node.token,
			Ast::Changes(node) => &node.token,
			Ast::Filter(node) => &node.token,
			Ast::Gate(node) => &node.token,
			Ast::For(node) => &node.token,
			Ast::From(node) => node.token(),
			Ast::Aggregate(node) => &node.token,
			Ast::Identifier(identifier) => &identifier.token,
			Ast::If(node) => &node.token,
			Ast::Infix(node) => &node.token,
			Ast::Assign(node) => &node.token,
			Ast::Let(node) => &node.token,
			Ast::Loop(node) => &node.token,
			Ast::Delete(node) => &node.token,
			Ast::Insert(node) => &node.token,
			Ast::Update(node) => &node.token,
			Ast::Take(node) => &node.token,
			Ast::Skip(node) => &node.token,
			Ast::List(node) => &node.token,
			Ast::Literal(node) => match node {
				AstLiteral::Bool(node) => &node.fragment,
				AstLiteral::Number(node) => &node.fragment,
				AstLiteral::Temporal(node) => &node.fragment,
				AstLiteral::Duration(node) => &node.fragment,
				AstLiteral::Text(node) => &node.fragment,
				AstLiteral::None(node) => &node.fragment,
			},
			Ast::Join(node) => match &**node {
				AstJoin::InnerJoin {
					token,
					..
				} => token,
				AstJoin::LeftJoin {
					token,
					..
				} => token,
				AstJoin::NaturalJoin {
					token,
					..
				} => token,
			},
			Ast::Lookup(node) => &node.token,
			Ast::Nop => &Fragment::None,
			Ast::Variable(node) => &node.token,
			Ast::Sort(node) => &node.token,
			Ast::SubQuery(node) => &node.token,
			Ast::Prefix(node) => node.node.token(),
			Ast::Map(node) => &node.token,
			Ast::Generator(node) => &node.token,
			Ast::Extend(node) => &node.token,
			Ast::Patch(node) => &node.token,
			Ast::Tuple(node) => &node.token,
			Ast::While(node) => &node.token,
			Ast::Wildcard(node) => &node.0,
			Ast::Window(node) => &node.token,
			Ast::StatementExpression(node) => node.expression.token(),
			Ast::Environment(node) => &node.token,
			Ast::Rownum(node) => &node.token,
			Ast::SystemColumn(node) => &node.token,
			Ast::DefFunction(node) => &node.token,
			Ast::Return(node) => &node.token,
			Ast::Match(node) => &node.token,
			Ast::Closure(node) => &node.token,
			Ast::Dispatch(node) => &node.token,
			Ast::Grant(node) => &node.token,
			Ast::Revoke(node) => &node.token,
			Ast::Identity(node) => &node.token,
			Ast::Require(node) => &node.token,
			Ast::Migrate(node) => &node.token,
			Ast::RollbackMigration(node) => &node.token,
			Ast::RunTests(node) => node.token(),
		}
	}

	pub fn value(&self) -> &str {
		match self {
			Ast::Identifier(ident) => ident.text(),
			_ => self.token().text(),
		}
	}
}

macro_rules! ast_accessor {
	($variant:ident, $type:ty, $fn_is:ident, $fn_as:ident, $label:expr) => {
		pub fn $fn_is(&self) -> bool {
			matches!(self, Ast::$variant(_))
		}
		pub fn $fn_as(&self) -> &$type {
			if let Ast::$variant(result) = self {
				result
			} else {
				panic!(concat!("not ", $label))
			}
		}
	};
}

impl Ast {
	pub fn is_ddl(&self) -> bool {
		matches!(
			self,
			Ast::Create(_)
				| Ast::Alter(_) | Ast::Drop(_)
				| Ast::Grant(_) | Ast::Revoke(_)
				| Ast::Migrate(_) | Ast::RollbackMigration(_)
				| Ast::RunTests(_)
		)
	}

	ast_accessor!(Identifier, UnqualifiedIdentifier, is_identifier, as_identifier, "identifier");
}

#[derive(Debug, PartialEq)]
pub struct AstCast {
	pub token: Fragment,
	pub paren: Fragment,
	pub expression: Box<Ast>,
	pub ty: AstType,
}

#[derive(Debug, PartialEq)]
pub struct AstApply {
	pub token: Fragment,
	pub operator: UnqualifiedIdentifier,
	pub params: Vec<Ast>,
	pub with: Option<AstOperatorWith>,
}

#[derive(Debug, PartialEq)]
pub struct AstCall {
	pub token: Fragment,
	pub function: MaybeQualifiedFunctionIdentifier,
	pub arguments: AstTuple,
}

#[derive(Debug, PartialEq)]
pub struct AstCallFunction {
	pub token: Fragment,
	pub function: MaybeQualifiedFunctionIdentifier,
	pub arguments: AstTuple,
	pub full_fragment: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstInlineKeyedValue {
	pub key: UnqualifiedIdentifier,
	pub value: Box<Ast>,
}

#[derive(Debug, PartialEq)]
pub struct AstInline {
	pub token: Fragment,
	pub keyed_values: Vec<AstInlineKeyedValue>,
}

impl AstInline {
	pub fn len(&self) -> usize {
		self.keyed_values.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

impl Index<usize> for AstInline {
	type Output = AstInlineKeyedValue;

	fn index(&self, index: usize) -> &Self::Output {
		&self.keyed_values[index]
	}
}
