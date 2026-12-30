// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::relationship::{RelationshipCatalog, RelationshipToCreate};
use reifydb_model::interface::catalog::{
	id::object::NamespaceId,
	relationship::{Relationship, RelationshipObject},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl RelationshipCatalog for CatalogImpl {
	fn create_relationship(
		&self,
		txn: &mut AdminTransaction,
		to_create: RelationshipToCreate,
	) -> Result<Relationship, ValueError> {
		CatalogImpl::create_relationship(self, txn, to_create)
	}

	fn drop_relationship(
		&self,
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		source: RelationshipObject,
		name: &str,
	) -> Result<(), ValueError> {
		CatalogImpl::drop_relationship(self, txn, namespace, source, name)
	}

	fn list_relationships_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Relationship>, ValueError> {
		CatalogImpl::list_relationships_all(self, txn)
	}

	fn find_relationship_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		source: RelationshipObject,
		name: &str,
	) -> Result<Option<Relationship>, ValueError> {
		CatalogImpl::find_relationship_by_name(self, txn, namespace, source, name)
	}
}
