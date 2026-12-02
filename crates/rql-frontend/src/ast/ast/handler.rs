// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::{
		ast::{Ast, create_object::AstVariant},
		identifier::{MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier},
	},
	bump::{BumpBox, BumpFragment},
	token::token::Token,
};

#[derive(Debug)]
pub struct AstCreateEvent<'bump> {
	pub token: Token<'bump>,
	pub name: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub variants: Vec<AstVariant<'bump>>,
}

#[derive(Debug)]
pub struct AstCreateHandler<'bump> {
	pub token: Token<'bump>,
	pub name: MaybeQualifiedTableIdentifier<'bump>,
	pub on_event: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub on_variant: BumpFragment<'bump>,
	pub body: Vec<Ast<'bump>>,
	pub body_source: String,
}

#[derive(Debug)]
pub struct AstCreateMigration<'bump> {
	pub token: Token<'bump>,
	pub name: String,
	pub body_source: String,
	pub rollback_body_source: Option<String>,
}

#[derive(Debug)]
pub struct AstMigrate<'bump> {
	pub token: Token<'bump>,
	pub target: Option<String>,
}

#[derive(Debug)]
pub struct AstRollbackMigration<'bump> {
	pub token: Token<'bump>,
	pub target: Option<String>,
}

#[derive(Debug)]
pub struct AstDispatch<'bump> {
	pub token: Token<'bump>,
	pub on_event: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub variant: BumpFragment<'bump>,
	pub fields: Vec<(BumpFragment<'bump>, BumpBox<'bump, Ast<'bump>>)>,
}
