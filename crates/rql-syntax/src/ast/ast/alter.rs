// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	ast::{
		ast::{
			AstInline,
			column::AstColumnToCreate,
			identity::{AstAlterAuthenticationMethod, AstAlterIdentity, AstAlterPolicy},
			query::AstLiteral,
		},
		identifier::{
			MaybeQualifiedNamespaceIdentifier, MaybeQualifiedSequenceIdentifier,
			MaybeQualifiedTableIdentifier,
		},
	},
	bump::BumpFragment,
	token::token::Token,
};

#[derive(Debug)]
pub enum AstAlter<'bump> {
	Sequence(AstAlterSequence<'bump>),
	Policy(AstAlterPolicy<'bump>),
	AuthenticationMethod(AstAlterAuthenticationMethod<'bump>),
	Table(AstAlterTable<'bump>),
	RemoteNamespace(AstAlterRemoteNamespace<'bump>),
	Identity(AstAlterIdentity<'bump>),
}

#[derive(Debug)]
pub struct AstAlterTable<'bump> {
	pub token: Token<'bump>,
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub action: AstAlterTableAction<'bump>,
}

#[derive(Debug)]
pub enum AstAlterTableAction<'bump> {
	AddColumn {
		column: AstColumnToCreate<'bump>,
	},
	DropColumn {
		column: BumpFragment<'bump>,
	},
	RenameColumn {
		old_name: BumpFragment<'bump>,
		new_name: BumpFragment<'bump>,
	},
	DropPartition {
		spec: AstInline<'bump>,
		remove_registry: bool,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstAlterSequence<'bump> {
	pub token: Token<'bump>,
	pub sequence: MaybeQualifiedSequenceIdentifier<'bump>,
	pub column: BumpFragment<'bump>,
	pub value: AstLiteral<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstAlterRemoteNamespace<'bump> {
	pub token: Token<'bump>,
	pub namespace: MaybeQualifiedNamespaceIdentifier<'bump>,
	pub grpc: BumpFragment<'bump>,
}
