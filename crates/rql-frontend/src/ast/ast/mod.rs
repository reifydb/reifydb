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

use crate::{
	ast::{
		ast::{
			alter::AstAlter,
			column::AstType,
			control::{
				AstAssign, AstBlock, AstBreak, AstContinue, AstDefFunction, AstFor, AstIf, AstLet,
				AstLoop, AstReturn, AstStatementExpression, AstWhile,
			},
			create::AstCreate,
			create_object::AstRunTests,
			create_view::AstSubQuery,
			dml::{AstAppend, AstDelete, AstInsert, AstUpdate},
			drop::AstDrop,
			expression::{
				AstBetween, AstClosure, AstEnvironment, AstIdentity, AstInfix, AstMatch, AstPrefix,
				AstRequire, AstRownum, AstSystemColumn, AstTuple, AstVariable, AstWildcard,
			},
			handler::{AstDispatch, AstMigrate, AstRollbackMigration},
			identity::{AstGrant, AstRevoke},
			query::{
				AstAggregate, AstAssert, AstChanges, AstDescribe, AstDistinct, AstExtend, AstFilter,
				AstFrom, AstGate, AstGenerator, AstJoin, AstList, AstLiteral, AstLookup, AstMap,
				AstOperatorWith, AstPatch, AstSkip, AstSort, AstTake, AstWindow,
			},
		},
		identifier::{MaybeQualifiedFunctionIdentifier, UnqualifiedIdentifier},
	},
	bump::{BumpBox, BumpFragment},
	token::token::Token,
};

#[derive(Debug)]
pub struct AstStatement<'bump> {
	pub nodes: Vec<Ast<'bump>>,
	pub has_pipes: bool,
	pub is_output: bool,
	pub rql: &'bump str,
}

impl<'bump> AstStatement<'bump> {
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

impl<'bump> Index<usize> for AstStatement<'bump> {
	type Output = Ast<'bump>;

	fn index(&self, index: usize) -> &Self::Output {
		self.nodes.index(index)
	}
}

impl<'bump> IntoIterator for AstStatement<'bump> {
	type Item = Ast<'bump>;
	type IntoIter = std::vec::IntoIter<Self::Item>;

	fn into_iter(self) -> Self::IntoIter {
		self.nodes.into_iter()
	}
}

#[derive(Debug, Default)]
pub enum Ast<'bump> {
	Aggregate(AstAggregate<'bump>),
	Append(AstAppend<'bump>),
	Assert(AstAssert<'bump>),
	Apply(AstApply<'bump>),
	Between(AstBetween<'bump>),
	Block(AstBlock<'bump>),
	Break(AstBreak<'bump>),
	Call(AstCall<'bump>),
	CallFunction(AstCallFunction<'bump>),
	Cast(AstCast<'bump>),
	Continue(AstContinue<'bump>),
	Create(BumpBox<'bump, AstCreate<'bump>>),
	Alter(BumpBox<'bump, AstAlter<'bump>>),
	Drop(AstDrop<'bump>),
	Describe(AstDescribe<'bump>),
	Distinct(AstDistinct<'bump>),
	Changes(AstChanges<'bump>),
	Filter(AstFilter<'bump>),
	Gate(AstGate<'bump>),
	For(AstFor<'bump>),
	From(AstFrom<'bump>),
	Identifier(UnqualifiedIdentifier<'bump>),
	If(AstIf<'bump>),
	Infix(AstInfix<'bump>),
	Inline(AstInline<'bump>),
	Assign(AstAssign<'bump>),
	Let(AstLet<'bump>),
	Loop(AstLoop<'bump>),
	Delete(AstDelete<'bump>),
	Insert(AstInsert<'bump>),
	Update(AstUpdate<'bump>),
	Join(BumpBox<'bump, AstJoin<'bump>>),
	Lookup(BumpBox<'bump, AstLookup<'bump>>),
	Take(AstTake<'bump>),
	Skip(AstSkip<'bump>),
	List(AstList<'bump>),
	Literal(AstLiteral<'bump>),
	#[default]
	Nop,
	Variable(AstVariable<'bump>),
	Environment(AstEnvironment<'bump>),
	Sort(AstSort<'bump>),
	SubQuery(AstSubQuery<'bump>),
	Prefix(AstPrefix<'bump>),
	Map(AstMap<'bump>),
	Generator(AstGenerator<'bump>),
	Extend(AstExtend<'bump>),
	Patch(AstPatch<'bump>),
	Tuple(AstTuple<'bump>),
	While(AstWhile<'bump>),
	Wildcard(AstWildcard<'bump>),
	Window(AstWindow<'bump>),
	StatementExpression(AstStatementExpression<'bump>),
	Rownum(AstRownum<'bump>),
	SystemColumn(AstSystemColumn<'bump>),
	DefFunction(AstDefFunction<'bump>),
	Return(AstReturn<'bump>),
	Match(AstMatch<'bump>),
	Closure(AstClosure<'bump>),
	Dispatch(AstDispatch<'bump>),
	Grant(AstGrant<'bump>),
	Revoke(AstRevoke<'bump>),
	Identity(AstIdentity<'bump>),
	Require(AstRequire<'bump>),
	Migrate(AstMigrate<'bump>),
	RollbackMigration(AstRollbackMigration<'bump>),
	RunTests(AstRunTests<'bump>),
}

impl<'bump> Ast<'bump> {
	pub fn token(&self) -> &Token<'bump> {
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
				AstLiteral::Boolean(node) => &node.0,
				AstLiteral::Number(node) => &node.0,
				AstLiteral::Temporal(node) => &node.0,
				AstLiteral::Duration(node) => &node.0,
				AstLiteral::Text(node) => &node.0,
				AstLiteral::None(node) => &node.0,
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
			Ast::Nop => unreachable!(),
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
			_ => self.token().value(),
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

impl<'bump> Ast<'bump> {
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

	ast_accessor!(Identifier, UnqualifiedIdentifier<'bump>, is_identifier, as_identifier, "identifier");
}

#[derive(Debug)]
pub struct AstCast<'bump> {
	pub token: Token<'bump>,
	pub paren: Token<'bump>,
	pub expression: BumpBox<'bump, Ast<'bump>>,
	pub ty: AstType<'bump>,
}

#[derive(Debug)]
pub struct AstApply<'bump> {
	pub token: Token<'bump>,
	pub operator: UnqualifiedIdentifier<'bump>,
	pub params: Vec<Ast<'bump>>,
	pub with: Option<AstOperatorWith<'bump>>,
	pub rql: &'bump str,
}

#[derive(Debug)]
pub struct AstCall<'bump> {
	pub token: Token<'bump>,
	pub function: MaybeQualifiedFunctionIdentifier<'bump>,
	pub arguments: AstTuple<'bump>,
}

#[derive(Debug)]
pub struct AstCallFunction<'bump> {
	pub token: Token<'bump>,
	pub function: MaybeQualifiedFunctionIdentifier<'bump>,
	pub arguments: AstTuple<'bump>,
	pub full_fragment: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct AstInlineKeyedValue<'bump> {
	pub key: UnqualifiedIdentifier<'bump>,
	pub value: BumpBox<'bump, Ast<'bump>>,
}

#[derive(Debug)]
pub struct AstInline<'bump> {
	pub token: Token<'bump>,
	pub keyed_values: Vec<AstInlineKeyedValue<'bump>>,
}

impl<'bump> AstInline<'bump> {
	pub fn len(&self) -> usize {
		self.keyed_values.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

impl<'bump> Index<usize> for AstInline<'bump> {
	type Output = AstInlineKeyedValue<'bump>;

	fn index(&self, index: usize) -> &Self::Output {
		&self.keyed_values[index]
	}
}
