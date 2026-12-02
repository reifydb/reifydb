// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Index;

use crate::{
	ast::ast::{
		Ast,
		control::{AstBlock, AstFunctionParameter, LetValue},
	},
	bump::{BumpBox, BumpFragment},
	token::token::{Literal, Token, TokenKind},
};

#[derive(Debug, Clone, PartialEq)]
pub enum InfixOperator<'bump> {
	Add(Token<'bump>),
	As(Token<'bump>),
	AccessNamespace(Token<'bump>),
	AccessTable(Token<'bump>),
	Assign(Token<'bump>),
	Call(Token<'bump>),
	Subtract(Token<'bump>),
	Multiply(Token<'bump>),
	Divide(Token<'bump>),
	Rem(Token<'bump>),
	Equal(Token<'bump>),
	NotEqual(Token<'bump>),
	LessThan(Token<'bump>),
	LessThanEqual(Token<'bump>),
	GreaterThan(Token<'bump>),
	GreaterThanEqual(Token<'bump>),
	TypeAscription(Token<'bump>),
	And(Token<'bump>),
	Or(Token<'bump>),
	Xor(Token<'bump>),
	In(Token<'bump>),
	NotIn(Token<'bump>),
	Contains(Token<'bump>),
}

#[derive(Debug)]
pub struct AstInfix<'bump> {
	pub token: Token<'bump>,
	pub left: BumpBox<'bump, Ast<'bump>>,
	pub operator: InfixOperator<'bump>,
	pub right: BumpBox<'bump, Ast<'bump>>,
	pub full_fragment: BumpFragment<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralNumber<'bump>(pub Token<'bump>);

impl<'bump> AstLiteralNumber<'bump> {
	pub fn value(&self) -> &str {
		self.0.fragment.text()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralTemporal<'bump>(pub Token<'bump>);

impl<'bump> AstLiteralTemporal<'bump> {
	pub fn value(&self) -> &str {
		self.0.fragment.text()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralDuration<'bump>(pub Token<'bump>);

impl<'bump> AstLiteralDuration<'bump> {
	pub fn value(&self) -> &str {
		self.0.fragment.text()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralText<'bump>(pub Token<'bump>);

impl<'bump> AstLiteralText<'bump> {
	pub fn value(&self) -> &str {
		self.0.fragment.text()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralBoolean<'bump>(pub Token<'bump>);

impl<'bump> AstLiteralBoolean<'bump> {
	pub fn value(&self) -> bool {
		self.0.kind == TokenKind::Literal(Literal::True)
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralNone<'bump>(pub Token<'bump>);

impl<'bump> AstLiteralNone<'bump> {
	pub fn value(&self) -> &str {
		self.0.fragment.text()
	}
}

#[derive(Debug)]
pub struct AstPrefix<'bump> {
	pub operator: AstPrefixOperator<'bump>,
	pub node: BumpBox<'bump, Ast<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstPrefixOperator<'bump> {
	Plus(Token<'bump>),
	Negate(Token<'bump>),
	Not(Token<'bump>),
}

impl<'bump> AstPrefixOperator<'bump> {
	pub fn token(&self) -> &Token<'bump> {
		match self {
			AstPrefixOperator::Plus(token) => token,
			AstPrefixOperator::Negate(token) => token,
			AstPrefixOperator::Not(token) => token,
		}
	}
}

#[derive(Debug)]
pub struct AstTuple<'bump> {
	pub token: Token<'bump>,
	pub nodes: Vec<Ast<'bump>>,
}

impl<'bump> AstTuple<'bump> {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

impl<'bump> Index<usize> for AstTuple<'bump> {
	type Output = Ast<'bump>;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

#[derive(Debug)]
pub struct AstBetween<'bump> {
	pub token: Token<'bump>,
	pub value: BumpBox<'bump, Ast<'bump>>,
	pub lower: BumpBox<'bump, Ast<'bump>>,
	pub upper: BumpBox<'bump, Ast<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstWildcard<'bump>(pub Token<'bump>);

#[derive(Debug, Clone, PartialEq)]
pub struct AstVariable<'bump> {
	pub token: Token<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstRownum<'bump> {
	pub token: Token<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstSystemColumn<'bump> {
	pub token: Token<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstEnvironment<'bump> {
	pub token: Token<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstIdentity<'bump> {
	pub token: Token<'bump>,
}

#[derive(Debug)]
pub struct AstRequire<'bump> {
	pub token: Token<'bump>,
	pub body: BumpBox<'bump, Ast<'bump>>,
}

impl<'bump> AstVariable<'bump> {
	pub fn name(&self) -> &str {
		let text = self.token.value();
		text.strip_prefix('$').unwrap_or(text)
	}
}

#[derive(Debug)]
pub enum AstMatchArm<'bump> {
	Value {
		pattern: BumpBox<'bump, Ast<'bump>>,
		guard: Option<BumpBox<'bump, Ast<'bump>>>,
		result: LetValue<'bump>,
	},

	Condition {
		condition: BumpBox<'bump, Ast<'bump>>,
		guard: Option<BumpBox<'bump, Ast<'bump>>>,
		result: LetValue<'bump>,
	},

	Else {
		result: LetValue<'bump>,
	},
}

#[derive(Debug)]
pub struct AstMatch<'bump> {
	pub token: Token<'bump>,
	pub subject: Option<BumpBox<'bump, Ast<'bump>>>,
	pub arms: Vec<AstMatchArm<'bump>>,
}

#[derive(Debug)]
pub struct AstClosure<'bump> {
	pub token: Token<'bump>,
	pub parameters: Vec<AstFunctionParameter<'bump>>,
	pub body: AstBlock<'bump>,
}
