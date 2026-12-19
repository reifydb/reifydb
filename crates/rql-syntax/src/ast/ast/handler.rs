// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{Ast, create_object::AstVariant},
	identifier::{MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier},
};

#[derive(Debug)]
pub struct AstCreateEvent {
	pub token: Fragment,
	pub name: MaybeQualifiedSumTypeIdentifier,
	pub variants: Vec<AstVariant>,
}

#[derive(Debug)]
pub struct AstCreateHandler {
	pub token: Fragment,
	pub name: MaybeQualifiedTableIdentifier,
	pub on_event: MaybeQualifiedSumTypeIdentifier,
	pub on_variant: Fragment,
	pub body: Vec<Ast>,
	pub body_source: String,
}

#[derive(Debug)]
pub struct AstCreateMigration {
	pub token: Fragment,
	pub name: String,
	pub body_source: String,
	pub rollback_body_source: Option<String>,
}

#[derive(Debug)]
pub struct AstMigrate {
	pub token: Fragment,
	pub target: Option<String>,
}

#[derive(Debug)]
pub struct AstRollbackMigration {
	pub token: Fragment,
	pub target: Option<String>,
}

#[derive(Debug)]
pub struct AstDispatch {
	pub token: Fragment,
	pub on_event: MaybeQualifiedSumTypeIdentifier,
	pub variant: Fragment,
	pub fields: Vec<(Fragment, Box<Ast>)>,
}
