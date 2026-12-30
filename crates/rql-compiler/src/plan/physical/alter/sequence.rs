// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	error::diagnostic::catalog::table_not_found,
	interface::resolved::{
		ResolvedNamespace,
		column::ResolvedColumn,
		meta::{ResolvedSequence, Sequence},
		object::ResolvedObject,
		table::ResolvedTable,
	},
};
use reifydb_rql_plan::{logical, nodes::create::AlterSequenceNode, physical::PhysicalPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::physical::Compiler;

impl Compiler {
	pub(crate) fn compile_alter_sequence(
		&mut self,
		rx: &mut Transaction<'_>,
		alter: logical::AlterSequenceNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = alter.sequence.namespace.iter().map(|n| n.text()).collect();

		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = match alter.sequence.namespace.first() {
				Some(first) => first.with_text(ns_segments.join("::")),
				None => Fragment::internal("default"),
			};
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: ns_segments.join("::"),
				name: String::new(),
				fragment: ns_fragment,
			}
			.into());
		};

		let table_name = alter.sequence.name.text();
		let Some(table) = self.catalog.find_table_by_name(rx, namespace.id(), table_name)? else {
			return_error!(table_not_found(alter.sequence.name.to_owned(), namespace.name(), table_name));
		};

		let column_name = alter.column.name.text();
		let Some(column) = table.columns.iter().find(|c| c.name == column_name).cloned() else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Column,
				namespace: namespace.name().to_string(),
				name: column_name.to_string(),
				fragment: alter.column.name.to_owned(),
			}
			.into());
		};

		let namespace_fragment = Fragment::internal(namespace.name());
		let resolved_namespace = ResolvedNamespace::new(namespace_fragment, namespace.clone());

		let sequence_def = Sequence {
			name: table_name.to_string(),
			current_value: 1,
			increment: 1,
		};
		let resolved_sequence =
			ResolvedSequence::new(alter.sequence.name.to_owned(), resolved_namespace.clone(), sequence_def);

		let table_fragment = Fragment::internal(table_name);
		let resolved_table = ResolvedTable::new(table_fragment, resolved_namespace, table);

		let resolved_source = ResolvedObject::Table(resolved_table);
		let resolved_column = ResolvedColumn::new(alter.column.name.to_owned(), resolved_source, column);

		Ok(PhysicalPlan::AlterSequence(AlterSequenceNode {
			sequence: resolved_sequence,
			column: resolved_column,
			value: alter.value,
		}))
	}
}
