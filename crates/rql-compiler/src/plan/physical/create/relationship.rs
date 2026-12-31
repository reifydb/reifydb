// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::interface::catalog::{
	id::{column::ColumnId, object::NamespaceId},
	relationship::{RelationshipCardinality, RelationshipObject},
};
use reifydb_rql_plan::{
	logical,
	nodes::create::{CreateRelationshipNode, RelationshipJunction},
	physical::PhysicalPlan,
};
use reifydb_rql_syntax::ast::{ast::create::AstRelationshipCardinality, identifier::MaybeQualifiedTableIdentifier};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::{logical::resolver::NAMESPACE_DEFAULT, physical::Compiler};

impl Compiler {
	pub(crate) fn compile_create_relationship(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::CreateRelationshipNode,
	) -> Result<PhysicalPlan, ValueError> {
		let namespace = resolve_relationship_namespace(self, rx, &create.source)?;
		let (source, source_column) =
			resolve_object_column(self, rx, namespace, &create.source, &create.source_column)?;
		let (target, target_column) =
			resolve_object_column(self, rx, namespace, &create.target, &create.target_column)?;

		let cardinality = map_cardinality(create.cardinality);

		let junction = match (cardinality, create.junction) {
			(RelationshipCardinality::ManyToMany, Some(j)) => {
				let (object, jsrc) =
					resolve_object_column(self, rx, namespace, &j.table, &j.source_column)?;
				let (_, jtgt) = resolve_object_column(self, rx, namespace, &j.table, &j.target_column)?;
				Some(RelationshipJunction {
					object,
					source_column: jsrc,
					target_column: jtgt,
				})
			}
			(RelationshipCardinality::ManyToMany, None) => {
				return Err(CatalogError::InvalidRelationship {
					reason: "N:M cardinality requires a THROUGH junction table".to_string(),
					fragment: create.name.to_owned(),
				}
				.into());
			}
			(_, Some(_)) => {
				return Err(CatalogError::InvalidRelationship {
					reason: "THROUGH junction is only valid for N:M cardinality".to_string(),
					fragment: create.name.to_owned(),
				}
				.into());
			}
			(_, None) => None,
		};

		Ok(PhysicalPlan::CreateRelationship(CreateRelationshipNode {
			namespace,
			name: create.name.to_owned(),
			source,
			source_column,
			target,
			target_column,
			junction,
			cardinality,
		}))
	}
}

fn resolve_relationship_namespace(
	compiler: &Compiler,
	rx: &mut Transaction<'_>,
	source: &MaybeQualifiedTableIdentifier,
) -> Result<NamespaceId, ValueError> {
	let segments: Vec<&str> = source.namespace.iter().map(|n| n.text()).collect();
	if segments.is_empty() {
		let Some(ns) = compiler.catalog.find_namespace_by_name(rx, NAMESPACE_DEFAULT)? else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: NAMESPACE_DEFAULT.to_string(),
				name: String::new(),
				fragment: Fragment::internal(NAMESPACE_DEFAULT),
			}
			.into());
		};
		return Ok(ns.id());
	}
	let Some(ns) = compiler.catalog.find_namespace_by_segments(rx, &segments)? else {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Namespace,
			namespace: segments.join("::"),
			name: String::new(),
			fragment: Fragment::internal(segments.join("::")),
		}
		.into());
	};
	Ok(ns.id())
}

fn resolve_object_column(
	compiler: &Compiler,
	rx: &mut Transaction<'_>,
	namespace_default: NamespaceId,
	object: &MaybeQualifiedTableIdentifier,
	column: &Fragment,
) -> Result<(RelationshipObject, ColumnId), ValueError> {
	let namespace = if object.namespace.is_empty() {
		namespace_default
	} else {
		let segments: Vec<&str> = object.namespace.iter().map(|n| n.text()).collect();
		let Some(ns) = compiler.catalog.find_namespace_by_segments(rx, &segments)? else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: segments.join("::"),
				name: String::new(),
				fragment: Fragment::internal(segments.join("::")),
			}
			.into());
		};
		ns.id()
	};

	let object_name = object.name.text();
	let (id, columns): (RelationshipObject, _) =
		if let Some(table) = compiler.catalog.find_table_by_name(rx, namespace, object_name)? {
			(table.id.into(), compiler.catalog.list_columns(rx, table.id)?)
		} else if let Some(view) = compiler.catalog.find_view_by_name(rx, namespace, object_name)? {
			(view.id().into(), view.columns().to_vec())
		} else if let Some(series) = compiler.catalog.find_series_by_name(rx, namespace, object_name)? {
			(series.id.into(), series.columns)
		} else if let Some(ringbuffer) = compiler.catalog.find_ringbuffer_by_name(rx, namespace, object_name)? {
			(ringbuffer.id.into(), ringbuffer.columns)
		} else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Table,
				namespace: compiler.catalog.get_namespace(rx, namespace)?.name().to_string(),
				name: object_name.to_string(),
				fragment: object.name.to_owned(),
			}
			.into());
		};

	let column_name = column.text();
	let Some(c) = columns.iter().find(|c| c.name == column_name) else {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Column,
			namespace: compiler.catalog.get_namespace(rx, namespace)?.name().to_string(),
			name: format!("{}.{}", object_name, column_name),
			fragment: column.to_owned(),
		}
		.into());
	};

	Ok((id, c.id))
}

fn map_cardinality(c: AstRelationshipCardinality) -> RelationshipCardinality {
	match c {
		AstRelationshipCardinality::OneToOne => RelationshipCardinality::OneToOne,
		AstRelationshipCardinality::ManyToOne => RelationshipCardinality::ManyToOne,
		AstRelationshipCardinality::OneToMany => RelationshipCardinality::OneToMany,
		AstRelationshipCardinality::ManyToMany => RelationshipCardinality::ManyToMany,
	}
}
