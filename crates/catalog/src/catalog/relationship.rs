// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		change::CatalogTrackRelationshipChangeOperations,
		id::{column::ColumnId, object::NamespaceId},
		relationship::{Relationship, RelationshipCardinality, RelationshipJunction, RelationshipObject},
	},
	key::catalog::object::{TableKey, ViewKey},
};
use reifydb_transaction::{
	change::relationship::TransactionalRelationshipChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::{instrument, warn};

use crate::{
	CatalogStore,
	catalog::Catalog,
	error::{CatalogError, kind::CatalogObjectKind},
	store::relationship::create::RelationshipToCreate as StoreRelationshipToCreate,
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

impl From<RelationshipToCreate> for StoreRelationshipToCreate {
	fn from(value: RelationshipToCreate) -> Self {
		StoreRelationshipToCreate {
			name: value.name,
			namespace: value.namespace,
			source: value.source,
			source_column: value.source_column,
			target: value.target,
			target_column: value.target_column,
			junction: value.junction,
			cardinality: value.cardinality,
		}
	}
}

impl Catalog {
	#[instrument(name = "catalog::relationship::create", level = "info", skip(self, txn, to_create))]
	pub fn create_relationship(
		&self,
		txn: &mut AdminTransaction,
		to_create: RelationshipToCreate,
	) -> Result<Relationship, ValueError> {
		self.reject_subscription_queue_namespace(to_create.namespace, &to_create.name)?;
		let junction = to_create.junction.as_ref().map(|junction| junction.object);
		for object in [to_create.source, to_create.target].into_iter().chain(junction) {
			match object {
				RelationshipObject::Table(id) => txn.mark_read(&TableKey::new(id).into())?,
				RelationshipObject::View(id) => txn.mark_read(&ViewKey::new(id).into())?,
			}
		}
		let rel = CatalogStore::create_relationship(txn, to_create.into())?;
		txn.track_relationship_created(rel.clone())?;
		Ok(rel)
	}

	#[instrument(name = "catalog::relationship::drop", level = "info", skip(self, txn, source))]
	pub fn drop_relationship(
		&self,
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		source: impl Into<RelationshipObject>,
		name: &str,
	) -> Result<(), ValueError> {
		let rel = match self.find_relationship_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace,
			source,
			name,
		)? {
			Some(rel) => rel,
			None => {
				let ns = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace)?;
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Relationship,
					namespace: ns.name().to_string(),
					name: name.to_string(),
					fragment: Fragment::None,
				}
				.into());
			}
		};
		CatalogStore::drop_relationship(txn, rel.id)?;
		txn.track_relationship_deleted(rel)?;
		Ok(())
	}

	#[instrument(name = "catalog::relationship::list_all", level = "trace", skip(self, txn))]
	pub fn list_relationships_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Relationship>, ValueError> {
		CatalogStore::list_relationships(txn)
	}

	#[instrument(name = "catalog::relationship::find_by_name", level = "trace", skip(self, txn, source))]
	pub fn find_relationship_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		source: impl Into<RelationshipObject>,
		name: &str,
	) -> Result<Option<Relationship>, ValueError> {
		let source = source.into();
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(rel) =
					self.cache.find_relationship_by_name_at(namespace, source, name, cmd.version())
				{
					return Ok(Some(rel));
				}
				if let Some(rel) = CatalogStore::find_relationship_by_name(
					&mut Transaction::Command(&mut *cmd),
					namespace,
					source,
					name,
				)? {
					warn!(
						"Relationship '{}' for source {:?} in namespace {:?} found in storage but not in CatalogCache",
						name, source, namespace
					);
					return Ok(Some(rel));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(rel) = TransactionalRelationshipChanges::find_relationship_by_name(
					admin, namespace, source, name,
				) {
					return Ok(Some(rel.clone()));
				}
				if TransactionalRelationshipChanges::is_relationship_deleted_by_name(
					admin, namespace, source, name,
				) {
					return Ok(None);
				}
				if let Some(rel) = self.cache.find_relationship_by_name_at(
					namespace,
					source,
					name,
					admin.version(),
				) {
					return Ok(Some(rel));
				}
				if let Some(rel) = CatalogStore::find_relationship_by_name(
					&mut Transaction::Admin(&mut *admin),
					namespace,
					source,
					name,
				)? {
					warn!(
						"Relationship '{}' for source {:?} in namespace {:?} found in storage but not in CatalogCache",
						name, source, namespace
					);
					return Ok(Some(rel));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(rel) =
					self.cache.find_relationship_by_name_at(namespace, source, name, qry.version())
				{
					return Ok(Some(rel));
				}
				if let Some(rel) = CatalogStore::find_relationship_by_name(
					&mut Transaction::Query(&mut *qry),
					namespace,
					source,
					name,
				)? {
					warn!(
						"Relationship '{}' for source {:?} in namespace {:?} found in storage but not in CatalogCache",
						name, source, namespace
					);
					return Ok(Some(rel));
				}
				Ok(None)
			}
			Transaction::Test(mut t) => {
				if let Some(rel) = TransactionalRelationshipChanges::find_relationship_by_name(
					t.inner, namespace, source, name,
				) {
					return Ok(Some(rel.clone()));
				}
				if TransactionalRelationshipChanges::is_relationship_deleted_by_name(
					t.inner, namespace, source, name,
				) {
					return Ok(None);
				}
				if let Some(rel) = CatalogStore::find_relationship_by_name(
					&mut Transaction::Test(Box::new(t.reborrow())),
					namespace,
					source,
					name,
				)? {
					return Ok(Some(rel));
				}
				Ok(None)
			}
		}
	}
}
