// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::table::TableColumnToCreate,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::interface::catalog::ringbuffer::EvictionVisibility;
use reifydb_rql_syntax::{
	ast::ast::{column::AstType, create_object::AstCreateTable},
	bump::BumpFragment,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, value::constraint::TypeConstraint};

use crate::{
	convert_data_type_with_constraints,
	plan::logical::{
		Compiler, LogicalPlan,
		create::{
			catalog_partition_by, column::ColumnOwner, node::CreateTableNode,
			reject_unsupported_partition_columns,
		},
		reserved::reject_reserved_column_name,
		syntax,
		time_domain::{TimeDeclaration, resolve_declared_source_time},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_table(
		&self,
		ast: AstCreateTable<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let mut columns: Vec<TableColumnToCreate> = vec![];

		let table_ns_segments: Vec<&str> = ast.table.namespace.iter().map(|n| n.text()).collect();

		for col in ast.columns.into_iter() {
			reject_reserved_column_name(&col.name.to_owned())?;
			let constraint = match &col.ty {
				AstType::Qualified {
					namespace,
					name,
				} => self.resolve_sumtype_constraint(tx, namespace, name, false)?,
				AstType::Optional(inner) => match inner.as_ref() {
					AstType::Qualified {
						namespace,
						name,
					} => self.resolve_sumtype_constraint(tx, namespace, name, true)?,
					_ => convert_data_type_with_constraints(&col.ty)?,
				},
				_ => convert_data_type_with_constraints(&col.ty)?,
			};

			let name = col.name.to_owned();
			let ty_fragment = col.ty.name_fragment().to_owned();
			let fragment = Fragment::merge_all([name.clone(), ty_fragment]);
			let settings =
				self.column_settings(tx, &col, constraint, &table_ns_segments, ColumnOwner::Table)?;

			columns.push(TableColumnToCreate {
				name,
				fragment,
				constraint: settings.constraint,
				properties: settings.properties,
				auto_increment: settings.auto_increment,
				dictionary_id: settings.dictionary_id,
			});
		}

		let partition_by = catalog_partition_by(&ast.partition_by);

		for pb_col in &ast.partition_by {
			if !columns.iter().any(|c| c.name.text() == pb_col.name.as_str()) {
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Column,
					namespace: table_ns_segments.join("::"),
					name: pb_col.name.clone(),
					fragment: Fragment::internal(pb_col.name.as_str()),
				}
				.into());
			}
		}
		reject_unsupported_partition_columns(
			columns.iter().map(|c| (c.name.text(), &c.constraint, c.dictionary_id.is_some())),
			&ast.partition_by,
		)?;

		let table = ast.table;
		let row_ttl =
			ast.settings.as_ref().and_then(|s| s.ttl.as_ref()).map(|t| t.duration.fragment.to_owned());

		let (ttl, persistent, ttl_eviction) = match ast.settings {
			Some(settings) => (
				settings.ttl.map(Self::compile_ttl).transpose()?,
				settings.persistent.is_none_or(|p| p.value),
				syntax::eviction_visibility(settings.ttl_eviction),
			),
			None => (None, true, EvictionVisibility::Silent),
		};

		let time = resolve_declared_source_time(
			&TimeDeclaration::from(&ast.time_declaration),
			columns.iter().map(|c| (c.name.text(), c.constraint.get_type(), c.dictionary_id.is_some())),
			row_ttl,
		)?;

		Ok(LogicalPlan::CreateTable(CreateTableNode {
			table,
			if_not_exists: ast.if_not_exists,
			columns,
			partition_by,
			ttl,
			persistent,
			ttl_eviction,
			time,
		}))
	}

	pub(crate) fn resolve_sumtype_constraint(
		&self,
		tx: &mut Transaction<'_>,
		namespace: &BumpFragment<'bump>,
		name: &BumpFragment<'bump>,
		optional: bool,
	) -> Result<TypeConstraint, ValueError> {
		let ns_name = namespace.text();
		let type_name = name.text();
		let ns = self.catalog.find_namespace_by_segments(tx, &[ns_name])?;
		let sumtype = ns
			.and_then(|ns| self.catalog.find_sumtype_by_name(tx, ns.id(), type_name).transpose())
			.transpose()?;

		let Some(def) = sumtype else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Enum,
				namespace: ns_name.to_string(),
				name: type_name.to_string(),
				fragment: Fragment::merge_all([namespace.to_owned(), name.to_owned()]),
			}
			.into());
		};

		Ok(TypeConstraint::sumtype(def.id).optional_if(optional))
	}
}
