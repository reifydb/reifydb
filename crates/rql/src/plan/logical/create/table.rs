// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::table::TableColumnToCreate,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::interface::catalog::ringbuffer::EvictionVisibility;
use reifydb_rql_frontend::{
	ast::ast::{
		column::{AstColumnProperty, AstType},
		create_object::AstCreateTable,
	},
	bump::BumpFragment,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::constraint::{Constraint, TypeConstraint},
};

use crate::{
	convert_data_type_with_constraints,
	plan::logical::{
		Compiler, LogicalPlan,
		create::{
			column_saturation_property, node::CreateTableNode, reject_column_default,
			reject_dictionary_on_decimal, reject_digest_partition_columns,
		},
		reserved::reject_reserved_column_name,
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
			let column_name = col.name.text().to_string();
			let mut constraint = match &col.ty {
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
			let column_type = constraint.get_type();

			let name = col.name.to_owned();
			let ty_fragment = col.ty.name_fragment().to_owned();
			let fragment = Fragment::merge_all([name.clone(), ty_fragment]);

			let mut auto_increment = false;
			let mut dictionary_id = None;
			let mut properties = vec![];

			for property in &col.properties {
				match property {
					AstColumnProperty::AutoIncrement => auto_increment = true,
					AstColumnProperty::Dictionary(dict_ident) => {
						let dict_ns_segments: Vec<&str> = if dict_ident.namespace.is_empty() {
							table_ns_segments.clone()
						} else {
							dict_ident.namespace.iter().map(|n| n.text()).collect()
						};
						let dict_name = dict_ident.name.text();

						let Some(namespace) = self
							.catalog
							.find_namespace_by_segments(tx, &dict_ns_segments)?
						else {
							return Err(CatalogError::NotFound {
								kind: CatalogObjectKind::Dictionary,
								namespace: dict_ns_segments.join("::"),
								name: dict_name.to_string(),
								fragment: dict_ident.name.to_owned(),
							}
							.into());
						};

						let Some(dictionary) = self.catalog.find_dictionary_by_name(
							tx,
							namespace.id(),
							dict_name,
						)?
						else {
							return Err(CatalogError::NotFound {
								kind: CatalogObjectKind::Dictionary,
								namespace: dict_ns_segments.join("::"),
								name: dict_name.to_string(),
								fragment: dict_ident.name.to_owned(),
							}
							.into());
						};

						reject_dictionary_on_decimal(
							&column_name,
							&column_type,
							col.name.to_owned(),
						)?;

						if column_type != dictionary.value_type {
							return Err(CatalogError::DictionaryTypeMismatch {
								column: column_name.clone(),
								column_type,
								dictionary: dict_name.to_string(),
								dictionary_value_type: dictionary.value_type,
								fragment: col.name.to_owned(),
							}
							.into());
						}

						dictionary_id = Some(dictionary.id);

						constraint = match constraint.is_optional() {
							true => TypeConstraint::optional_with_constraint(
								constraint.get_type(),
								Constraint::Dictionary(
									dictionary.id,
									dictionary.id_type,
								),
							),
							false => TypeConstraint::with_constraint(
								constraint.get_type(),
								Constraint::Dictionary(
									dictionary.id,
									dictionary.id_type,
								),
							),
						};
					}
					AstColumnProperty::Saturation(value) => {
						properties.push(column_saturation_property(value)?)
					}
					AstColumnProperty::Default(value) => return Err(reject_column_default(value)),
				}
			}

			columns.push(TableColumnToCreate {
				name,
				fragment,
				constraint,
				properties,
				auto_increment,
				dictionary_id,
			});
		}

		let partition_by: Vec<String> = ast.partition_by.iter().map(|s| s.to_string()).collect();

		for pb_col in &partition_by {
			if !columns.iter().any(|c| c.name.text() == pb_col.as_str()) {
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Column,
					namespace: table_ns_segments.join("::"),
					name: pb_col.clone(),
					fragment: Fragment::internal(pb_col.as_str()),
				}
				.into());
			}
		}
		reject_digest_partition_columns(
			columns.iter().map(|c| (c.name.text(), c.constraint.get_type())),
			&partition_by,
		)?;

		let table = ast.table;
		let row_ttl =
			ast.settings.as_ref().and_then(|s| s.ttl.as_ref()).map(|t| t.duration.fragment.to_owned());

		let (ttl, persistent, ttl_eviction) = match ast.settings {
			Some(settings) => (
				settings.ttl.map(Self::compile_ttl).transpose()?,
				settings.persistent.is_none_or(|p| p.value),
				settings.ttl_eviction,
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

		Ok(match optional {
			true => TypeConstraint::optional_sumtype(def.id),
			false => TypeConstraint::sumtype(def.id),
		})
	}
}
