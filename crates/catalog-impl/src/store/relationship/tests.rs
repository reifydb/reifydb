// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{
		buffer::{RingBufferId, SeriesId},
		column::ColumnId,
		object::{NamespaceId, TableId, ViewId},
	},
	relationship::{RelationshipCardinality, RelationshipJunction, RelationshipObject},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::fragment::Fragment;

use crate::{
	CatalogStore,
	store::relationship::{
		create::RelationshipToCreate,
		object::{object_code, read_object},
	},
};

const OBJECTS: [(u8, RelationshipObject); 7] = [
	(0, RelationshipObject::Table(TableId::persistent(20001))),
	(1, RelationshipObject::Table(TableId::volatile(20001))),
	(2, RelationshipObject::View(ViewId(20001))),
	(3, RelationshipObject::Series(SeriesId::persistent(20001))),
	(4, RelationshipObject::Series(SeriesId::volatile(20001))),
	(5, RelationshipObject::RingBuffer(RingBufferId::persistent(20001))),
	(6, RelationshipObject::RingBuffer(RingBufferId::volatile(20001))),
];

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

#[test]
fn the_code_of_a_stored_object_never_changes() {
	// These bytes are on disk, so another number reads an existing relationship as one between other objects.
	for (code, object) in OBJECTS {
		assert_eq!(object_code(object), code, "{object:?}");
		assert_eq!(read_object(20001, code, "test").unwrap(), object, "{code}");
	}
	assert!(read_object(20001, 7, "test").is_err(), "an unknown code must never be read as a table");
}

#[test]
fn a_relationship_keeps_the_kind_of_every_object() {
	// A series read back as a table with the same number joins rows that have nothing to do with each other.
	for (code, object) in OBJECTS {
		let mut txn = create_test_admin_transaction();
		CatalogStore::create_relationship(
			&mut txn,
			RelationshipToCreate {
				name: Fragment::internal("r"),
				namespace: NamespaceId(1),
				source: object,
				source_column: ColumnId(1),
				target: object,
				target_column: ColumnId(2),
				junction: Some(RelationshipJunction {
					object,
					source_column: ColumnId(3),
					target_column: ColumnId(4),
				}),
				cardinality: RelationshipCardinality::ManyToMany,
			},
		)
		.unwrap();
		let listed = CatalogStore::list_relationships(&mut Transaction::Admin(&mut txn)).unwrap();
		let stored = listed.iter().find(|own| own.name == "r").expect("the relationship is stored");
		let junction = stored.junction.as_ref().map(|junction| junction.object);
		assert_eq!((stored.source, stored.target, junction), (object, object, Some(object)), "{code}");
	}
}
