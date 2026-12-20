// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{Ast, AstStatement, column::AstType, expression::AstVariable},
	identifier::UnqualifiedIdentifier,
};

#[derive(Debug, PartialEq)]
pub enum LetValue {
	Expression(Box<Ast>),
	Statement(AstStatement),
}

#[derive(Debug, PartialEq)]
pub struct AstLet {
	pub token: Fragment,
	pub name: UnqualifiedIdentifier,
	pub value: LetValue,
}

#[derive(Debug, PartialEq)]
pub struct AstAssign {
	pub token: Fragment,
	pub variable: AstVariable,
	pub value: LetValue,
}

#[derive(Debug, PartialEq)]
pub struct AstBlock {
	pub token: Fragment,
	pub statements: Vec<AstStatement>,
}

#[derive(Debug, PartialEq)]
pub struct AstLoop {
	pub token: Fragment,
	pub body: AstBlock,
}

#[derive(Debug, PartialEq)]
pub struct AstWhile {
	pub token: Fragment,
	pub condition: Box<Ast>,
	pub body: AstBlock,
}

#[derive(Debug, PartialEq)]
pub struct AstFor {
	pub token: Fragment,
	pub variable: AstVariable,
	pub iterable: LetValue,
	pub body: AstBlock,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstBreak {
	pub token: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstContinue {
	pub token: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstIf {
	pub token: Fragment,
	pub condition: Box<Ast>,
	pub then_block: AstBlock,
	pub else_ifs: Vec<AstElseIf>,
	pub else_block: Option<AstBlock>,
}

#[derive(Debug, PartialEq)]
pub struct AstElseIf {
	pub token: Fragment,
	pub condition: Box<Ast>,
	pub then_block: AstBlock,
}

#[derive(Debug, PartialEq)]
pub struct AstStatementExpression {
	pub expression: Box<Ast>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstFunctionParameter {
	pub token: Fragment,
	pub variable: AstVariable,
	pub type_annotation: Option<AstType>,
}

#[derive(Debug, PartialEq)]
pub struct AstDefFunction {
	pub token: Fragment,
	pub name: UnqualifiedIdentifier,
	pub parameters: Vec<AstFunctionParameter>,
	pub return_type: Option<AstType>,
	pub body: AstBlock,
}

#[derive(Debug, PartialEq)]
pub struct AstReturn {
	pub token: Fragment,
	pub value: Option<LetValue>,
}
