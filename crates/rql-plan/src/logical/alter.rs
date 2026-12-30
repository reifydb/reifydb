// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::table::TableColumnToCreate;
use reifydb_rql_syntax::ast::identifier::MaybeQualifiedTableIdentifier;
use reifydb_value::fragment::Fragment;

#[derive(Debug)]
pub struct AlterTableNode {
	pub table: MaybeQualifiedTableIdentifier,
	pub action: AlterTableAction,
}

#[derive(Debug)]
pub enum AlterTableAction {
	AddColumn {
		column: TableColumnToCreate,
	},
	DropColumn {
		column: Fragment,
	},
	RenameColumn {
		old_name: Fragment,
		new_name: Fragment,
	},
	DropPartition {
		values: Vec<(Fragment, String)>,
		remove_registry: bool,
	},
}

#[derive(Debug)]
pub struct AlterRemoteNamespaceNode {
	pub namespace: Vec<Fragment>,
	pub grpc: Fragment,
}
