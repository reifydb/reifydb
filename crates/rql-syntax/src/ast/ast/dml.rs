// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::{
		ast::{Ast, AstStatement, create_view::AstSubQuery, expression::AstVariable, query::AstList},
		identifier::UnresolvedObjectIdentifier,
	},
	bump::BumpBox,
	token::token::Token,
};

#[derive(Debug)]
pub struct AstDelete<'bump> {
	pub token: Token<'bump>,
	pub target: UnresolvedObjectIdentifier<'bump>,
	pub filter: BumpBox<'bump, Ast<'bump>>,
	pub take: Option<BumpBox<'bump, Ast<'bump>>>,
	pub returning: Option<Vec<Ast<'bump>>>,
}

#[derive(Debug)]
pub struct AstInsert<'bump> {
	pub token: Token<'bump>,
	pub target: UnresolvedObjectIdentifier<'bump>,
	pub source: BumpBox<'bump, Ast<'bump>>,
	pub with_options: Option<AstInsertWith<'bump>>,
	pub returning: Option<Vec<Ast<'bump>>>,
}

#[derive(Debug)]
pub struct AstInsertWith<'bump> {
	pub token: Token<'bump>,
	pub deduplication_key: Option<BumpBox<'bump, Ast<'bump>>>,
	pub not_before: Option<BumpBox<'bump, Ast<'bump>>>,
}

#[derive(Debug)]
pub struct AstUpdate<'bump> {
	pub token: Token<'bump>,
	pub target: UnresolvedObjectIdentifier<'bump>,
	pub assignments: Vec<Ast<'bump>>,
	pub filter: BumpBox<'bump, Ast<'bump>>,
	pub take: Option<BumpBox<'bump, Ast<'bump>>>,
	pub returning: Option<Vec<Ast<'bump>>>,
}

#[derive(Debug)]
pub enum AstAppend<'bump> {
	IntoVariable {
		token: Token<'bump>,
		target: AstVariable<'bump>,
		source: AstAppendSource<'bump>,
	},

	Query {
		token: Token<'bump>,
		with: AstSubQuery<'bump>,
	},
}

impl<'bump> AstAppend<'bump> {
	pub fn token(&self) -> &Token<'bump> {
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

#[derive(Debug)]
pub enum AstAppendSource<'bump> {
	Statement(AstStatement<'bump>),

	Inline(AstList<'bump>),
}
