// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Index;

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{
		Ast,
		create_view::AstSubQuery,
		expression::{
			AstLiteralBoolean, AstLiteralDuration, AstLiteralNone, AstLiteralNumber, AstLiteralTemporal,
			AstLiteralText, AstVariable,
		},
		token::AstToken,
	},
	identifier::{MaybeQualifiedColumnIdentifier, UnresolvedObjectIdentifier},
};

#[derive(Debug, PartialEq)]
pub struct AstAssert {
	pub token: Fragment,

	pub node: Option<Box<Ast>>,

	pub body: Option<String>,

	pub expect_error: bool,
	pub message: Option<Fragment>,
}

#[derive(Debug, PartialEq)]
pub enum AstDescribe {
	Query {
		token: Fragment,
		node: Box<Ast>,
	},
}

#[derive(Debug, PartialEq)]
pub struct AstFilter {
	pub token: Fragment,
	pub node: Box<Ast>,
}

#[derive(Debug, PartialEq)]
pub struct AstGate {
	pub token: Fragment,
	pub node: Box<Ast>,
}

#[derive(Debug, PartialEq)]
pub enum AstFrom {
	Source {
		token: Fragment,
		source: UnresolvedObjectIdentifier,
		index_name: Option<Fragment>,
	},
	Variable {
		token: Fragment,
		variable: AstVariable,
	},
	Environment {
		token: Fragment,
	},
	Inline {
		token: Fragment,
		list: AstList,
	},
	Generator(AstGenerator),
}

#[derive(Debug, PartialEq)]
pub struct AstAggregate {
	pub token: Fragment,
	pub by: Vec<Ast>,
	pub map: Vec<Ast>,
	pub with: Option<AstOperatorWith>,
}

impl AstFrom {
	pub fn token(&self) -> &Fragment {
		match self {
			AstFrom::Source {
				token,
				..
			} => token,
			AstFrom::Variable {
				token,
				..
			} => token,
			AstFrom::Inline {
				token,
				..
			} => token,
			AstFrom::Generator(generator) => &generator.token,
			AstFrom::Environment {
				token,
			} => token,
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstTakeValue {
	Literal(usize),
	Variable(Fragment),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstTake {
	pub token: Fragment,
	pub take: AstTakeValue,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstSkip {
	pub token: Fragment,
	pub skip: AstTakeValue,
}

#[derive(Debug, PartialEq)]
pub struct AstList {
	pub token: Fragment,
	pub nodes: Vec<Ast>,
}

impl AstList {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

impl Index<usize> for AstList {
	type Output = Ast;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstLiteral {
	Bool(AstLiteralBoolean),
	Number(AstLiteralNumber),
	Text(AstLiteralText),
	Temporal(AstLiteralTemporal),
	Duration(AstLiteralDuration),
	None(AstLiteralNone),
}

impl AstLiteral {
	pub fn fragment(self) -> Fragment {
		match self {
			AstLiteral::Bool(literal) => literal.fragment,
			AstLiteral::Number(literal) => literal.fragment,
			AstLiteral::Text(literal) => literal.fragment,
			AstLiteral::Temporal(literal) => literal.fragment,
			AstLiteral::Duration(literal) => literal.fragment,
			AstLiteral::None(literal) => literal.fragment,
		}
	}

	pub fn lifted(&self) -> Option<u32> {
		match self {
			AstLiteral::Bool(literal) => literal.lifted,
			AstLiteral::Number(literal) => literal.lifted,
			AstLiteral::Text(literal) => literal.lifted,
			AstLiteral::Temporal(literal) => literal.lifted,
			AstLiteral::Duration(literal) => literal.lifted,
			AstLiteral::None(literal) => literal.lifted,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum JoinConnector {
	#[default]
	And,
	Or,
}

#[derive(Debug, PartialEq)]
pub struct AstJoinExpressionPair {
	pub first: Box<Ast>,
	pub second: Box<Ast>,
	pub connector: Option<JoinConnector>,
	pub fragment: Fragment,
}

#[derive(Debug, PartialEq)]
pub struct AstUsingClause {
	pub token: Fragment,
	pub pairs: Vec<AstJoinExpressionPair>,
}

#[derive(Debug, PartialEq)]
pub enum AstJoin {
	InnerJoin {
		token: Fragment,
		subquery: AstSubQuery,
		using_clause: AstUsingClause,
		alias: Fragment,
		with: Option<AstOperatorWith>,
	},
	LeftJoin {
		token: Fragment,
		subquery: AstSubQuery,
		using_clause: AstUsingClause,
		alias: Fragment,
		with: Option<AstOperatorWith>,
	},
	NaturalJoin {
		token: Fragment,
		subquery: AstSubQuery,
		join_type: Option<AstJoinType>,
		alias: Fragment,
		with: Option<AstOperatorWith>,
	},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AstJoinType {
	Inner,
	#[default]
	Left,
}

#[derive(Debug, PartialEq)]
pub struct AstLookup {
	pub token: Fragment,
	pub join_type: AstJoinType,
	pub subquery: AstSubQuery,
	pub using_clause: AstUsingClause,
	pub alias: Fragment,
	pub with: Option<AstOperatorWith>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstChanges {
	pub token: Fragment,
	pub with: Option<AstOperatorWith>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDistinct {
	pub token: Fragment,
	pub columns: Vec<MaybeQualifiedColumnIdentifier>,
	pub with: Option<AstOperatorWith>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstSort {
	pub token: Fragment,
	pub columns: Vec<MaybeQualifiedColumnIdentifier>,
	pub directions: Vec<Option<Fragment>>,
}

#[derive(Debug, PartialEq)]
pub struct AstMap {
	pub token: Fragment,
	pub nodes: Vec<Ast>,
}

impl Index<usize> for AstMap {
	type Output = Ast;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

impl AstMap {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

#[derive(Debug, PartialEq)]
pub struct AstGenerator {
	pub token: Fragment,
	pub name: Fragment,
	pub nodes: Vec<Ast>,
}

impl Index<usize> for AstGenerator {
	type Output = Ast;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

impl AstGenerator {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

#[derive(Debug, PartialEq)]
pub struct AstExtend {
	pub token: Fragment,
	pub nodes: Vec<Ast>,
}

impl Index<usize> for AstExtend {
	type Output = Ast;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

impl AstExtend {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

#[derive(Debug, PartialEq)]
pub struct AstPatch {
	pub token: Fragment,
	pub assignments: Vec<Ast>,
}

impl AstPatch {
	pub fn len(&self) -> usize {
		self.assignments.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

impl Index<usize> for AstPatch {
	type Output = Ast;

	fn index(&self, index: usize) -> &Self::Output {
		&self.assignments[index]
	}
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AstWindowKind {
	Tumbling,
	Sliding,
	Rolling,
	Session,
}

#[derive(Debug, PartialEq)]
pub struct AstWindow {
	pub token: Fragment,
	pub kind: AstWindowKind,
	pub with: Option<AstOperatorWith>,
	pub aggregations: Vec<Ast>,
	pub group_by: Vec<Ast>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstOperatorWith {
	pub token: Fragment,
	pub entries: Vec<AstOperatorWithEntry>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstOperatorWithEntry {
	pub key: AstOperatorWithKey,
	pub value: Option<AstOperatorWithValue>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstOperatorWithKey {
	Word(Fragment),
	Column(MaybeQualifiedColumnIdentifier),
}

impl AstOperatorWithKey {
	pub fn word(&self) -> Option<&str> {
		match self {
			AstOperatorWithKey::Word(token) => Some(token.text()),
			AstOperatorWithKey::Column(_) => None,
		}
	}

	pub fn fragment(&self) -> Fragment {
		match self {
			AstOperatorWithKey::Word(token) => token.to_owned(),
			AstOperatorWithKey::Column(column) => column.name.to_owned(),
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstOperatorWithValue {
	Literal(AstToken),
	Word(AstToken),
	Block(Vec<AstOperatorWithEntry>),
}
