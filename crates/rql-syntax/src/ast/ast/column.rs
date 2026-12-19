// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::{
		ast::{Ast, query::AstLiteral},
		identifier::{
			MaybeQualifiedColumnIdentifier, MaybeQualifiedDictionaryIdentifier,
			MaybeQualifiedIndexIdentifier, MaybeQualifiedTableIdentifier,
		},
	},
	bump::{BumpBox, BumpFragment},
	token::token::Token,
};

#[derive(Debug, Clone, PartialEq)]
pub enum AstType<'bump> {
	Named(BumpFragment<'bump>),
	Parameterized {
		name: BumpFragment<'bump>,
		params: Vec<AstTypeParameter<'bump>>,
	},
	Optional(Box<AstType<'bump>>),
	Qualified {
		namespace: BumpFragment<'bump>,
		name: BumpFragment<'bump>,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstTypeParameter<'bump> {
	Type(AstType<'bump>),
	Literal(AstLiteral<'bump>),
}

impl<'bump> AstTypeParameter<'bump> {
	pub fn fragment(&self) -> BumpFragment<'bump> {
		match self {
			AstTypeParameter::Type(ty) => *ty.name_fragment(),
			AstTypeParameter::Literal(literal) => literal.clone().fragment(),
		}
	}
}

impl<'bump> AstType<'bump> {
	pub fn name_fragment(&self) -> &BumpFragment<'bump> {
		match self {
			AstType::Named(fragment) => fragment,
			AstType::Parameterized {
				name,
				..
			} => name,
			AstType::Optional(inner) => inner.name_fragment(),
			AstType::Qualified {
				name,
				..
			} => name,
		}
	}

	pub fn namespace_fragment(&self) -> Option<&BumpFragment<'bump>> {
		match self {
			AstType::Qualified {
				namespace,
				..
			} => Some(namespace),
			_ => None,
		}
	}
}

#[derive(Debug)]
pub struct AstColumnToCreate<'bump> {
	pub name: BumpFragment<'bump>,
	pub ty: AstType<'bump>,
	pub properties: Vec<AstColumnProperty<'bump>>,
}

#[derive(Debug)]
pub enum AstColumnProperty<'bump> {
	AutoIncrement,
	Dictionary(MaybeQualifiedDictionaryIdentifier<'bump>),
	Saturation(BumpBox<'bump, Ast<'bump>>),
	Default(BumpBox<'bump, Ast<'bump>>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AstIndexType {
	#[default]
	Index,
	Unique,
	Primary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AstSortDirection {
	Asc,
	Desc,
}

#[derive(Debug)]
pub struct AstCreateIndex<'bump> {
	pub token: Token<'bump>,
	pub index_type: AstIndexType,
	pub index: MaybeQualifiedIndexIdentifier<'bump>,
	pub columns: Vec<AstIndexColumn<'bump>>,
	pub filters: Vec<BumpBox<'bump, Ast<'bump>>>,
	pub map: Option<BumpBox<'bump, Ast<'bump>>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstIndexColumn<'bump> {
	pub column: MaybeQualifiedColumnIdentifier<'bump>,
	pub order: Option<AstSortDirection>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstPrimaryKey<'bump> {
	pub columns: Vec<AstIndexColumn<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstColumnPropertyKind {
	Saturation,
	Default,
}

#[derive(Debug)]
pub struct AstColumnPropertyEntry<'bump> {
	pub kind: AstColumnPropertyKind,
	pub value: BumpBox<'bump, Ast<'bump>>,
}

#[derive(Debug)]
pub struct AstCreatePrimaryKey<'bump> {
	pub token: Token<'bump>,
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub columns: Vec<AstIndexColumn<'bump>>,
}

#[derive(Debug)]
pub struct AstCreateColumnProperty<'bump> {
	pub token: Token<'bump>,
	pub column: MaybeQualifiedColumnIdentifier<'bump>,
	pub properties: Vec<AstColumnPropertyEntry<'bump>>,
}
