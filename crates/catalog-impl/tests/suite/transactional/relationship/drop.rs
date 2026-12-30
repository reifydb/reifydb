// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::relationship::RelationshipToCreate;
use reifydb_catalog_impl::cache_of;
use reifydb_model::{common::CommitVersion, interface::catalog::relationship::RelationshipCardinality};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::{
	change::relationship::TransactionalRelationshipChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

use super::common::SourceFixture;

#[test]
fn uncommitted_drop_is_reflected_within_txn() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_drop_a");

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
		txn.commit().unwrap();
	}

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	catalog.drop_relationship(&mut txn, f.namespace, f.source_table, "owns").unwrap();

	// Same-txn lookup must miss.
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut txn), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(found.is_none(), "drop not visible within the same txn");

	// is_relationship_deleted_by_name must report true.
	assert!(TransactionalRelationshipChanges::is_relationship_deleted_by_name(
		&txn,
		f.namespace,
		f.source_table.into(),
		"owns",
	));
}

#[test]
fn a_relationship_created_and_dropped_in_one_txn_is_gone() {
	// A drop must hide an earlier create in the same txn, otherwise lookups return the dropped relationship.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_drop_same_txn");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let find = |txn: &mut AdminTransaction| {
		catalog.find_relationship_by_name(&mut Transaction::Admin(txn), f.namespace, f.source_table, "owns")
			.unwrap()
	};
	let dropped = catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
	catalog.drop_relationship(&mut txn, f.namespace, f.source_table, "owns").unwrap();
	assert_eq!(find(&mut txn), None, "the dropped relationship must not be findable");

	let created = catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
	assert_ne!(created.id, dropped.id);
	assert_eq!(find(&mut txn).map(|relationship| relationship.id), Some(created.id));
}

#[test]
fn rolled_back_drop_leaves_relationship_intact() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_drop_b");

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
		txn.commit().unwrap();
	}

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	catalog.drop_relationship(&mut txn, f.namespace, f.source_table, "owns").unwrap();
	txn.rollback().unwrap();

	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut probe), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(found.is_some(), "rolled-back drop removed relationship");
}

#[test]
fn committed_drop_is_invisible_in_new_txn() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_drop_c");

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
		txn.commit().unwrap();
	}

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.drop_relationship(&mut txn, f.namespace, f.source_table, "owns").unwrap();
		txn.commit().unwrap();
	}

	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut probe), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(found.is_none());
	assert!(cache_of(&catalog)
		.find_relationship_by_name_at(f.namespace, f.source_table, "owns", CommitVersion(u64::MAX))
		.is_none());
}

fn mk_rel(f: &SourceFixture, name: &str) -> RelationshipToCreate {
	RelationshipToCreate {
		name: Fragment::internal(name),
		namespace: f.namespace,
		source: f.source_table.into(),
		source_column: f.source_column,
		target: f.target_table.into(),
		target_column: f.target_column,
		junction: None,
		cardinality: RelationshipCardinality::OneToMany,
	}
}
