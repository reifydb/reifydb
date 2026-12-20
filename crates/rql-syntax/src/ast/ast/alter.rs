// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{
		AstInline,
		column::AstColumnToCreate,
		identity::{AstAlterAuthenticationMethod, AstAlterIdentity, AstAlterPolicy},
		query::AstLiteral,
	},
	identifier::{
		MaybeQualifiedNamespaceIdentifier, MaybeQualifiedSequenceIdentifier, MaybeQualifiedTableIdentifier,
	},
};

#[derive(Debug, PartialEq)]
pub enum AstAlter {
	Sequence(AstAlterSequence),
	Policy(AstAlterPolicy),
	AuthenticationMethod(AstAlterAuthenticationMethod),
	Table(AstAlterTable),
	RemoteNamespace(AstAlterRemoteNamespace),
	Identity(AstAlterIdentity),
}

#[derive(Debug, PartialEq)]
pub struct AstAlterTable {
	pub token: Fragment,
	pub table: MaybeQualifiedTableIdentifier,
	pub action: AstAlterTableAction,
}

#[derive(Debug, PartialEq)]
pub enum AstAlterTableAction {
	AddColumn {
		column: AstColumnToCreate,
	},
	DropColumn {
		column: Fragment,
	},
	RenameColumn {
		old_name: Fragment,
		new_name: Fragment,
	},
	DropPartition {
		spec: AstInline,
		remove_registry: bool,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstAlterSequence {
	pub token: Fragment,
	pub sequence: MaybeQualifiedSequenceIdentifier,
	pub column: Fragment,
	pub value: AstLiteral,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstAlterRemoteNamespace {
	pub token: Fragment,
	pub namespace: MaybeQualifiedNamespaceIdentifier,
	pub grpc: Fragment,
}
