// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Index;

use reifydb_value::fragment::Fragment;

use crate::{
	ast::{
		ast::{
			Ast,
			create_view::AstSubQuery,
			expression::{
				AstLiteralBoolean, AstLiteralDuration, AstLiteralNone, AstLiteralNumber,
				AstLiteralTemporal, AstLiteralText, AstVariable,
			},
		},
		identifier::{MaybeQualifiedColumnIdentifier, UnresolvedObjectIdentifier},
	},
	bump::{BumpBox, BumpFragment},
	token::token::Token,
};

#[derive(Debug)]
pub struct AstAssert<'bump> {
	pub token: Token<'bump>,

	pub node: Option<BumpBox<'bump, Ast<'bump>>>,

	pub body: Option<String>,

	pub expect_error: bool,
	pub message: Option<Token<'bump>>,
	pub rql: &'bump str,
}

#[derive(Debug)]
pub enum AstDescribe<'bump> {
	Query {
		token: Token<'bump>,
		node: BumpBox<'bump, Ast<'bump>>,
	},
}

#[derive(Debug)]
pub struct AstFilter<'bump> {
	pub token: Token<'bump>,
	pub node: BumpBox<'bump, Ast<'bump>>,
	pub rql: &'bump str,
}

#[derive(Debug)]
pub struct AstGate<'bump> {
	pub token: Token<'bump>,
	pub node: BumpBox<'bump, Ast<'bump>>,
	pub rql: &'bump str,
}

#[derive(Debug)]
pub enum AstFrom<'bump> {
	Source {
		token: Token<'bump>,
		source: UnresolvedObjectIdentifier<'bump>,
		index_name: Option<BumpFragment<'bump>>,
	},
	Variable {
		token: Token<'bump>,
		variable: AstVariable<'bump>,
	},
	Environment {
		token: Token<'bump>,
	},
	Inline {
		token: Token<'bump>,
		list: AstList<'bump>,
	},
	Generator(AstGenerator<'bump>),
}

#[derive(Debug)]
pub struct AstAggregate<'bump> {
	pub token: Token<'bump>,
	pub by: Vec<Ast<'bump>>,
	pub map: Vec<Ast<'bump>>,
	pub with: Option<AstOperatorWith<'bump>>,
	pub rql: &'bump str,
}

impl<'bump> AstFrom<'bump> {
	pub fn token(&self) -> &Token<'bump> {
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
pub enum AstTakeValue<'bump> {
	Literal(usize),
	Variable(Token<'bump>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstTake<'bump> {
	pub token: Token<'bump>,
	pub take: AstTakeValue<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstSkip<'bump> {
	pub token: Token<'bump>,
	pub skip: AstTakeValue<'bump>,
}

#[derive(Debug)]
pub struct AstList<'bump> {
	pub token: Token<'bump>,
	pub nodes: Vec<Ast<'bump>>,
}

impl<'bump> AstList<'bump> {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

impl<'bump> Index<usize> for AstList<'bump> {
	type Output = Ast<'bump>;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstLiteral<'bump> {
	Bool(AstLiteralBoolean<'bump>),
	Number(AstLiteralNumber<'bump>),
	Text(AstLiteralText<'bump>),
	Temporal(AstLiteralTemporal<'bump>),
	Duration(AstLiteralDuration<'bump>),
	None(AstLiteralNone<'bump>),
}

impl<'bump> AstLiteral<'bump> {
	pub fn fragment(self) -> BumpFragment<'bump> {
		match self {
			AstLiteral::Bool(literal) => literal.0.fragment,
			AstLiteral::Number(literal) => literal.0.fragment,
			AstLiteral::Text(literal) => literal.0.fragment,
			AstLiteral::Temporal(literal) => literal.0.fragment,
			AstLiteral::Duration(literal) => literal.0.fragment,
			AstLiteral::None(literal) => literal.0.fragment,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum JoinConnector {
	#[default]
	And,
	Or,
}

#[derive(Debug)]
pub struct AstJoinExpressionPair<'bump> {
	pub first: BumpBox<'bump, Ast<'bump>>,
	pub second: BumpBox<'bump, Ast<'bump>>,
	pub connector: Option<JoinConnector>,
	pub fragment: BumpFragment<'bump>,
}

#[derive(Debug)]
pub struct AstUsingClause<'bump> {
	pub token: Token<'bump>,
	pub pairs: Vec<AstJoinExpressionPair<'bump>>,
}

#[derive(Debug)]
pub enum AstJoin<'bump> {
	InnerJoin {
		token: Token<'bump>,
		subquery: AstSubQuery<'bump>,
		using_clause: AstUsingClause<'bump>,
		alias: BumpFragment<'bump>,
		with: Option<AstOperatorWith<'bump>>,
		rql: &'bump str,
	},
	LeftJoin {
		token: Token<'bump>,
		subquery: AstSubQuery<'bump>,
		using_clause: AstUsingClause<'bump>,
		alias: BumpFragment<'bump>,
		with: Option<AstOperatorWith<'bump>>,
		rql: &'bump str,
	},
	NaturalJoin {
		token: Token<'bump>,
		subquery: AstSubQuery<'bump>,
		join_type: Option<AstJoinType>,
		alias: BumpFragment<'bump>,
		with: Option<AstOperatorWith<'bump>>,
		rql: &'bump str,
	},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AstJoinType {
	Inner,
	#[default]
	Left,
}

#[derive(Debug)]
pub struct AstLookup<'bump> {
	pub token: Token<'bump>,
	pub join_type: AstJoinType,
	pub subquery: AstSubQuery<'bump>,
	pub using_clause: AstUsingClause<'bump>,
	pub alias: BumpFragment<'bump>,
	pub with: Option<AstOperatorWith<'bump>>,
	pub rql: &'bump str,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstChanges<'bump> {
	pub token: Token<'bump>,
	pub with: Option<AstOperatorWith<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDistinct<'bump> {
	pub token: Token<'bump>,
	pub columns: Vec<MaybeQualifiedColumnIdentifier<'bump>>,
	pub with: Option<AstOperatorWith<'bump>>,
	pub rql: &'bump str,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstSort<'bump> {
	pub token: Token<'bump>,
	pub columns: Vec<MaybeQualifiedColumnIdentifier<'bump>>,
	pub directions: Vec<Option<BumpFragment<'bump>>>,
	pub rql: &'bump str,
}

#[derive(Debug)]
pub struct AstMap<'bump> {
	pub token: Token<'bump>,
	pub nodes: Vec<Ast<'bump>>,
	pub rql: &'bump str,
}

impl<'bump> Index<usize> for AstMap<'bump> {
	type Output = Ast<'bump>;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

impl<'bump> AstMap<'bump> {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

#[derive(Debug)]
pub struct AstGenerator<'bump> {
	pub token: Token<'bump>,
	pub name: BumpFragment<'bump>,
	pub nodes: Vec<Ast<'bump>>,
}

impl<'bump> Index<usize> for AstGenerator<'bump> {
	type Output = Ast<'bump>;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

impl<'bump> AstGenerator<'bump> {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

#[derive(Debug)]
pub struct AstExtend<'bump> {
	pub token: Token<'bump>,
	pub nodes: Vec<Ast<'bump>>,
	pub rql: &'bump str,
}

impl<'bump> Index<usize> for AstExtend<'bump> {
	type Output = Ast<'bump>;

	fn index(&self, index: usize) -> &Self::Output {
		&self.nodes[index]
	}
}

impl<'bump> AstExtend<'bump> {
	pub fn len(&self) -> usize {
		self.nodes.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

#[derive(Debug)]
pub struct AstPatch<'bump> {
	pub token: Token<'bump>,
	pub assignments: Vec<Ast<'bump>>,
	pub rql: &'bump str,
}

impl<'bump> AstPatch<'bump> {
	pub fn len(&self) -> usize {
		self.assignments.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

impl<'bump> Index<usize> for AstPatch<'bump> {
	type Output = Ast<'bump>;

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

#[derive(Debug)]
pub struct AstWindow<'bump> {
	pub token: Token<'bump>,
	pub kind: AstWindowKind,
	pub with: Option<AstOperatorWith<'bump>>,
	pub aggregations: Vec<Ast<'bump>>,
	pub group_by: Vec<Ast<'bump>>,
	pub rql: &'bump str,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstOperatorWith<'bump> {
	pub token: Token<'bump>,
	pub entries: Vec<AstOperatorWithEntry<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstOperatorWithEntry<'bump> {
	pub key: AstOperatorWithKey<'bump>,
	pub value: Option<AstOperatorWithValue<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstOperatorWithKey<'bump> {
	Word(Token<'bump>),
	Column(MaybeQualifiedColumnIdentifier<'bump>),
}

impl<'bump> AstOperatorWithKey<'bump> {
	pub fn word(&self) -> Option<&str> {
		match self {
			AstOperatorWithKey::Word(token) => Some(token.fragment.text()),
			AstOperatorWithKey::Column(_) => None,
		}
	}

	pub fn fragment(&self) -> Fragment {
		match self {
			AstOperatorWithKey::Word(token) => token.fragment.to_owned(),
			AstOperatorWithKey::Column(column) => column.name.to_owned(),
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstOperatorWithValue<'bump> {
	Literal(Token<'bump>),
	Word(Token<'bump>),
	Block(Vec<AstOperatorWithEntry<'bump>>),
}
