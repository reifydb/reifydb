// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::object::NamespaceId,
	relationship::{Relationship, RelationshipObject},
};

pub trait TransactionalRelationshipChanges {
	fn find_relationship_by_name(
		&self,
		namespace: NamespaceId,
		source: RelationshipObject,
		name: &str,
	) -> Option<&Relationship>;

	fn is_relationship_deleted_by_name(
		&self,
		namespace: NamespaceId,
		source: RelationshipObject,
		name: &str,
	) -> bool;
}
