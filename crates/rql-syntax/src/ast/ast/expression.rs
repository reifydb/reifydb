// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Index;

use reifydb_value::fragment::Fragment;

use crate::ast::ast::{
	Ast,
	control::{AstBlock, AstFunctionParameter, LetValue},
};

#[derive(Debug, Clone, PartialEq)]
pub enum InfixOperator {
	Add(Fragment),
	As(Fragment),
	AccessNamespace(Fragment),
	AccessTable(Fragment),
	Assign(Fragment),
	Call(Fragment),
	Subtract(Fragment),
	Multiply(Fragment),
	Divide(Fragment),
	Rem(Fragment),
	Equal(Fragment),
	NotEqual(Fragment),
	LessThan(Fragment),
	LessThanEqual(Fragment),
	GreaterThan(Fragment),
	GreaterThanEqual(Fragment),
	TypeAscription(Fragment),
	And(Fragment),
	Or(Fragment),
	Xor(Fragment),
	In(Fragment),
	NotIn(Fragment),
	Contains(Fragment),
}

#[derive(Debug, PartialEq)]
pub struct AstInfix {
	pub token: Fragment,
	pub left: Box<Ast>,
	pub operator: InfixOperator,
	pub right: Box<Ast>,
	pub full_fragment: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralNumber {
	pub fragment: Fragment,
	pub lifted: Option<u32>,
}

impl AstLiteralNumber {
	pub fn value(&self) -> &str {
		self.fragment.text()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralTemporal {
	pub fragment: Fragment,
	pub lifted: Option<u32>,
}

impl AstLiteralTemporal {
	pub fn value(&self) -> &str {
		self.fragment.text()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralDuration {
	pub fragment: Fragment,
	pub lifted: Option<u32>,
}

impl AstLiteralDuration {
	pub fn value(&self) -> &str {
		self.fragment.text()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralText {
	pub fragment: Fragment,
	pub lifted: Option<u32>,
}

impl AstLiteralText {
	pub fn value(&self) -> &str {
		self.fragment.text()
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralBoolean {
	pub fragment: Fragment,
	pub lifted: Option<u32>,
}

impl AstLiteralBoolean {
	pub fn value(&self) -> bool {
		self.fragment.text().eq_ignore_ascii_case("true")
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstLiteralNone {
	pub fragment: Fragment,
	pub lifted: Option<u32>,
}

impl AstLiteralNone {
	pub fn value(&self) -> &str {
		self.fragment.text()
	}
}

#[derive(Debug, PartialEq)]
pub struct AstPrefix {
	pub operator: AstPrefixOperator,
	pub node: Box<Ast>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstPrefixOperator {
	Plus(Fragment),
	Negate(Fragment),
	Not(Fragment),
}

impl AstPrefixOperator {
	pub fn token(&self) -> &Fragment {
		match self {
			AstPrefixOperator::Plus(token) => token,
			AstPrefixOperator::Negate(token) => token,
			AstPrefixOperator::Not(token) => token,
		}
	}
}

#[derive(Debug, PartialEq)]
pub struct AstTuple {
	pub token: Fragment,
	pub nodes: Vec<Ast>,
}

impl AstTuple {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

impl Index<usize> for AstTuple {
	type Output = Ast;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

#[derive(Debug, PartialEq)]
pub struct AstBetween {
	pub token: Fragment,
	pub value: Box<Ast>,
	pub lower: Box<Ast>,
	pub upper: Box<Ast>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstWildcard(pub Fragment);

#[derive(Debug, Clone, PartialEq)]
pub struct AstVariable {
	pub token: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstRownum {
	pub token: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstSystemColumn {
	pub token: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstEnvironment {
	pub token: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstIdentity {
	pub token: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstRequire {
	pub token: Fragment,
	pub body: Box<Ast>,
}

impl AstVariable {
	pub fn name(&self) -> &str {
		let text = self.token.text();
		text.strip_prefix('$').unwrap_or(text)
	}
}

#[derive(Debug, PartialEq)]
pub enum AstMatchArm {
	Value {
		pattern: Box<Ast>,
		guard: Option<Box<Ast>>,
		result: LetValue,
	},

	Condition {
		condition: Box<Ast>,
		guard: Option<Box<Ast>>,
		result: LetValue,
	},

	Else {
		result: LetValue,
	},
}

#[derive(Debug, PartialEq)]
pub struct AstMatch {
	pub token: Fragment,
	pub subject: Option<Box<Ast>>,
	pub arms: Vec<AstMatchArm>,
}

#[derive(Debug, PartialEq)]
pub struct AstClosure {
	pub token: Fragment,
	pub parameters: Vec<AstFunctionParameter>,
	pub body: AstBlock,
}
