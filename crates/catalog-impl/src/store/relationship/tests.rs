// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{
		column::ColumnId,
		object::{NamespaceId, TableId},
	},
	relationship::{RelationshipCardinality, RelationshipJunction},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::fragment::Fragment;

use crate::{CatalogStore, store::relationship::create::RelationshipToCreate};

#[test]
fn a_relationship_to_a_volatile_table_keeps_the_durability() {
	// Without the three durability bytes a reloaded relationship joins persistent tables that never existed.
	let mut txn = create_test_admin_transaction();
	let source = TableId::volatile(20001);
	let target = TableId::volatile(20002);
	let junction = TableId::volatile(20003);

	CatalogStore::create_relationship(
		&mut txn,
		RelationshipToCreate {
			name: Fragment::internal("r"),
			namespace: NamespaceId(1),
			source: source.into(),
			source_column: ColumnId(1),
			target: target.into(),
			target_column: ColumnId(2),
			junction: Some(RelationshipJunction {
				object: junction.into(),
				source_column: ColumnId(3),
				target_column: ColumnId(4),
			}),
			cardinality: RelationshipCardinality::ManyToMany,
		},
	)
	.unwrap();

	let listed = CatalogStore::list_relationships(&mut Transaction::Admin(&mut txn)).unwrap();
	let stored = listed.iter().find(|relationship| relationship.name == "r").expect("the relationship is stored");
	assert_eq!(stored.source, source.into());
	assert_eq!(stored.target, target.into());
	assert_eq!(stored.junction.as_ref().map(|j| j.object), Some(junction.into()));
}
