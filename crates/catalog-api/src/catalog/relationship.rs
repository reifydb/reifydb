// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{column::ColumnId, object::NamespaceId},
	relationship::{Relationship, RelationshipCardinality, RelationshipJunction, RelationshipObject},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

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

pub trait RelationshipCatalog {
	fn create_relationship(
		&self,
		txn: &mut AdminTransaction,
		to_create: RelationshipToCreate,
	) -> Result<Relationship, ValueError>;

	fn drop_relationship(
		&self,
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		source: RelationshipObject,
		name: &str,
	) -> Result<(), ValueError>;

	fn list_relationships_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Relationship>, ValueError>;

	fn find_relationship_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		source: RelationshipObject,
		name: &str,
	) -> Result<Option<Relationship>, ValueError>;
}
