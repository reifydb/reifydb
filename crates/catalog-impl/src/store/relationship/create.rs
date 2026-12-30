// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{
		id::{column::ColumnId, object::NamespaceId},
		relationship::{Relationship, RelationshipCardinality, RelationshipJunction, RelationshipObject},
	},
	key::catalog::object::RelationshipKey,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	store::{
		relationship::{object::object_code, shape::relationship as relationship_shape},
		sequence::system::SystemSequence,
	},
};

#[derive(Debug, Clone)]
pub struct RelationshipToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub source: RelationshipObject,
	pub source_column: ColumnId,
	pub target: RelationshipObject,
	pub target_column: ColumnId,
	pub junction: Option<RelationshipJunction>,
	pub cardinality: RelationshipCardinality,
}

impl CatalogStore {
	pub(crate) fn create_relationship(
		txn: &mut AdminTransaction,
		to_create: RelationshipToCreate,
	) -> Result<Relationship, ValueError> {
		if to_create.cardinality.requires_junction() != to_create.junction.is_some() {
			return Err(CatalogError::RelationshipJunctionMismatch {
				fragment: to_create.name.clone(),
				cardinality: to_create.cardinality.as_str().to_string(),
				has_junction: to_create.junction.is_some(),
			}
			.into());
		}

		if let Some(_existing) = CatalogStore::find_relationship_by_name(
			&mut Transaction::Admin(&mut *txn),
			to_create.namespace,
			to_create.source,
			to_create.name.text(),
		)? {
			let namespace =
				CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), to_create.namespace)?;
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Relationship,
				namespace: namespace.name().to_string(),
				name: to_create.name.text().to_string(),
				fragment: to_create.name.clone(),
			}
			.into());
		}

		let id = SystemSequence::next_relationship_id(txn)?;

		let mut row = relationship_shape::allocate();
		relationship_shape::set_id(&mut row, id.0);
		relationship_shape::set_namespace_id(&mut row, to_create.namespace.0);
		relationship_shape::set_name(&mut row, to_create.name.text());
		relationship_shape::set_source_table_id(&mut row, to_create.source.number());
		relationship_shape::set_source_table_durability(&mut row, object_code(to_create.source));
		relationship_shape::set_source_column_id(&mut row, to_create.source_column.0);
		relationship_shape::set_target_table_id(&mut row, to_create.target.number());
		relationship_shape::set_target_table_durability(&mut row, object_code(to_create.target));
		relationship_shape::set_target_column_id(&mut row, to_create.target_column.0);

		let (junction_object, junction_code, junction_source_col, junction_target_col) = match &to_create
			.junction
		{
			Some(j) => (j.object.number(), object_code(j.object), j.source_column.0, j.target_column.0),
			None => (0, 0, 0, 0),
		};
		relationship_shape::set_junction_table_id(&mut row, junction_object);
		relationship_shape::set_junction_table_durability(&mut row, junction_code);
		relationship_shape::set_junction_source_column_id(&mut row, junction_source_col);
		relationship_shape::set_junction_target_column_id(&mut row, junction_target_col);
		relationship_shape::set_cardinality(&mut row, to_create.cardinality.as_code());

		txn.set(vec![(RelationshipKey::new(id).into(), row.freeze().into())])?;

		Ok(Relationship {
			id,
			namespace: to_create.namespace,
			name: to_create.name.text().to_string(),
			source: to_create.source,
			source_column: to_create.source_column,
			target: to_create.target,
			target_column: to_create.target_column,
			junction: to_create.junction,
			cardinality: to_create.cardinality,
		})
	}

	pub(crate) fn find_relationship_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		source: RelationshipObject,
		name: &str,
	) -> Result<Option<Relationship>, ValueError> {
		for rel in Self::list_relationships(rx)? {
			if rel.namespace == namespace && rel.source == source && rel.name == name {
				return Ok(Some(rel));
			}
		}
		Ok(None)
	}
}
