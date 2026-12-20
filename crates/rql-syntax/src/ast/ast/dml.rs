// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{Ast, AstStatement, create_view::AstSubQuery, expression::AstVariable, query::AstList},
	identifier::UnresolvedObjectIdentifier,
};

#[derive(Debug, PartialEq)]
pub struct AstDelete {
	pub token: Fragment,
	pub target: UnresolvedObjectIdentifier,
	pub filter: Box<Ast>,
	pub take: Option<Box<Ast>>,
	pub returning: Option<Vec<Ast>>,
}

#[derive(Debug, PartialEq)]
pub struct AstInsert {
	pub token: Fragment,
	pub target: UnresolvedObjectIdentifier,
	pub source: Box<Ast>,
	pub with_options: Option<AstInsertWith>,
	pub returning: Option<Vec<Ast>>,
}

#[derive(Debug, PartialEq)]
pub struct AstInsertWith {
	pub token: Fragment,
	pub deduplication_key: Option<Box<Ast>>,
	pub not_before: Option<Box<Ast>>,
}

#[derive(Debug, PartialEq)]
pub struct AstUpdate {
	pub token: Fragment,
	pub target: UnresolvedObjectIdentifier,
	pub assignments: Vec<Ast>,
	pub filter: Box<Ast>,
	pub take: Option<Box<Ast>>,
	pub returning: Option<Vec<Ast>>,
}

#[derive(Debug, PartialEq)]
pub enum AstAppend {
	IntoVariable {
		token: Fragment,
		target: AstVariable,
		source: AstAppendSource,
	},

	Query {
		token: Fragment,
		with: AstSubQuery,
	},
}

impl AstAppend {
	pub fn token(&self) -> &Fragment {
		match self {
			AstAppend::IntoVariable {
				token,
				..
			} => token,
			AstAppend::Query {
				token,
				..
			} => token,
		}
	}
}

#[derive(Debug, PartialEq)]
pub enum AstAppendSource {
	Statement(AstStatement),

	Inline(AstList),
}
