// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackRelationshipChangeOperations,
	id::object::{NamespaceId, TableId},
	relationship::Relationship,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalRelationshipChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackRelationshipChangeOperations for AdminTransaction {
	fn track_relationship_created(&mut self, relationship: Relationship) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(relationship),
			op: OperationType::Create,
		};
		self.changes.add_relationship_change(change);
		Ok(())
	}

	fn track_relationship_deleted(&mut self, relationship: Relationship) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(relationship),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_relationship_change(change);
		Ok(())
	}
}

impl TransactionalRelationshipChanges for AdminTransaction {
	fn find_relationship_by_name(
		&self,
		namespace: NamespaceId,
		source_table: TableId,
		name: &str,
	) -> Option<&Relationship> {
		self.changes.relationship.find_latest(
			|relationship| (relationship.namespace, relationship.source_table, relationship.name.as_str()),
			(namespace, source_table, name),
		)
	}

	fn is_relationship_deleted_by_name(&self, namespace: NamespaceId, source_table: TableId, name: &str) -> bool {
		self.changes.relationship.is_gone(
			|relationship| (relationship.namespace, relationship.source_table, relationship.name.as_str()),
			(namespace, source_table, name),
		)
	}
}
