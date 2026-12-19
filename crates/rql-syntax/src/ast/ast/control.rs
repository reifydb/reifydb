// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::{
		ast::{Ast, AstStatement, column::AstType, expression::AstVariable},
		identifier::UnqualifiedIdentifier,
	},
	bump::BumpBox,
	token::token::Token,
};

#[derive(Debug)]
pub enum LetValue<'bump> {
	Expression(BumpBox<'bump, Ast<'bump>>),
	Statement(AstStatement<'bump>),
}

#[derive(Debug)]
pub struct AstLet<'bump> {
	pub token: Token<'bump>,
	pub name: UnqualifiedIdentifier<'bump>,
	pub value: LetValue<'bump>,
}

#[derive(Debug)]
pub struct AstAssign<'bump> {
	pub token: Token<'bump>,
	pub variable: AstVariable<'bump>,
	pub value: LetValue<'bump>,
}

#[derive(Debug)]
pub struct AstBlock<'bump> {
	pub token: Token<'bump>,
	pub statements: Vec<AstStatement<'bump>>,
}

#[derive(Debug)]
pub struct AstLoop<'bump> {
	pub token: Token<'bump>,
	pub body: AstBlock<'bump>,
}

#[derive(Debug)]
pub struct AstWhile<'bump> {
	pub token: Token<'bump>,
	pub condition: BumpBox<'bump, Ast<'bump>>,
	pub body: AstBlock<'bump>,
}

#[derive(Debug)]
pub struct AstFor<'bump> {
	pub token: Token<'bump>,
	pub variable: AstVariable<'bump>,
	pub iterable: LetValue<'bump>,
	pub body: AstBlock<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstBreak<'bump> {
	pub token: Token<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstContinue<'bump> {
	pub token: Token<'bump>,
}

#[derive(Debug)]
pub struct AstIf<'bump> {
	pub token: Token<'bump>,
	pub condition: BumpBox<'bump, Ast<'bump>>,
	pub then_block: AstBlock<'bump>,
	pub else_ifs: Vec<AstElseIf<'bump>>,
	pub else_block: Option<AstBlock<'bump>>,
}

#[derive(Debug)]
pub struct AstElseIf<'bump> {
	pub token: Token<'bump>,
	pub condition: BumpBox<'bump, Ast<'bump>>,
	pub then_block: AstBlock<'bump>,
}

#[derive(Debug)]
pub struct AstStatementExpression<'bump> {
	pub expression: BumpBox<'bump, Ast<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstFunctionParameter<'bump> {
	pub token: Token<'bump>,
	pub variable: AstVariable<'bump>,
	pub type_annotation: Option<AstType<'bump>>,
}

#[derive(Debug)]
pub struct AstDefFunction<'bump> {
	pub token: Token<'bump>,
	pub name: UnqualifiedIdentifier<'bump>,
	pub parameters: Vec<AstFunctionParameter<'bump>>,
	pub return_type: Option<AstType<'bump>>,
	pub body: AstBlock<'bump>,
}

#[derive(Debug)]
pub struct AstReturn<'bump> {
	pub token: Token<'bump>,
	pub value: Option<LetValue<'bump>>,
}
