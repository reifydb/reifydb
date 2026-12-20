// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{Ast, query::AstLiteral},
	identifier::{
		MaybeQualifiedColumnIdentifier, MaybeQualifiedDictionaryIdentifier, MaybeQualifiedIndexIdentifier,
		MaybeQualifiedTableIdentifier,
	},
};

#[derive(Debug, Clone, PartialEq)]
pub enum AstType {
	Named(Fragment),
	Parameterized {
		name: Fragment,
		params: Vec<AstTypeParameter>,
	},
	Optional(Box<AstType>),
	Qualified {
		namespace: Fragment,
		name: Fragment,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstTypeParameter {
	Type(AstType),
	Literal(AstLiteral),
}

impl AstTypeParameter {
	pub fn fragment(&self) -> Fragment {
		match self {
			AstTypeParameter::Type(ty) => ty.name_fragment().clone(),
			AstTypeParameter::Literal(literal) => literal.clone().fragment(),
		}
	}
}

impl AstType {
	pub fn name_fragment(&self) -> &Fragment {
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

	pub fn namespace_fragment(&self) -> Option<&Fragment> {
		match self {
			AstType::Qualified {
				namespace,
				..
			} => Some(namespace),
			_ => None,
		}
	}
}

#[derive(Debug, PartialEq)]
pub struct AstColumnToCreate {
	pub name: Fragment,
	pub ty: AstType,
	pub properties: Vec<AstColumnProperty>,
}

#[derive(Debug, PartialEq)]
pub enum AstColumnProperty {
	AutoIncrement,
	Dictionary(MaybeQualifiedDictionaryIdentifier),
	Saturation(Box<Ast>),
	Default(Box<Ast>),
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

#[derive(Debug, PartialEq)]
pub struct AstCreateIndex {
	pub token: Fragment,
	pub index_type: AstIndexType,
	pub index: MaybeQualifiedIndexIdentifier,
	pub columns: Vec<AstIndexColumn>,
	pub filters: Vec<Box<Ast>>,
	pub map: Option<Box<Ast>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstIndexColumn {
	pub column: MaybeQualifiedColumnIdentifier,
	pub order: Option<AstSortDirection>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstPrimaryKey {
	pub columns: Vec<AstIndexColumn>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstColumnPropertyKind {
	Saturation,
	Default,
}

#[derive(Debug, PartialEq)]
pub struct AstColumnPropertyEntry {
	pub kind: AstColumnPropertyKind,
	pub value: Box<Ast>,
}

#[derive(Debug, PartialEq)]
pub struct AstCreatePrimaryKey {
	pub token: Fragment,
	pub table: MaybeQualifiedTableIdentifier,
	pub columns: Vec<AstIndexColumn>,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateColumnProperty {
	pub token: Fragment,
	pub column: MaybeQualifiedColumnIdentifier,
	pub properties: Vec<AstColumnPropertyEntry>,
}
