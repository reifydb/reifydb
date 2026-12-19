// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use reifydb_core::{error::diagnostic::catalog::namespace_not_found, interface::resolved::ResolvedNamespace};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::{
	logical::alter::table::{AlterTableAction as LogicalAlterTableAction, AlterTableNode as LogicalAlterTableNode},
	physical::{AlterTableAction, AlterTableNode, Compiler, PhysicalPlan},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_alter_table(
		&mut self,
		rx: &mut Transaction<'_>,
		alter: LogicalAlterTableNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = alter.table.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = alter.table.namespace.first() {
				let interned = n.to_owned();
				interned.with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let namespace_id = if let Some(n) = alter.table.namespace.first() {
			let interned = n.to_owned();
			interned.with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace);

		let action = match alter.action {
			LogicalAlterTableAction::AddColumn {
				column,
			} => AlterTableAction::AddColumn {
				column,
			},
			LogicalAlterTableAction::DropColumn {
				column,
			} => AlterTableAction::DropColumn {
				column: column.to_owned(),
			},
			LogicalAlterTableAction::RenameColumn {
				old_name,
				new_name,
			} => AlterTableAction::RenameColumn {
				old_name: old_name.to_owned(),
				new_name: new_name.to_owned(),
			},
			LogicalAlterTableAction::DropPartition {
				values,
				remove_registry,
			} => AlterTableAction::DropPartition {
				values,
				remove_registry,
			},
		};

		Ok(PhysicalPlan::AlterTable(AlterTableNode {
			namespace: resolved_namespace,
			table: alter.table.name.to_owned(),
			action,
			_phantom: PhantomData,
		}))
	}
}
