// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::relationship::RelationshipToCreate;
use reifydb_catalog_impl::cache_of;
use reifydb_model::{common::CommitVersion, interface::catalog::relationship::RelationshipCardinality};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

use super::common::SourceFixture;

#[test]
fn admin_txn_find_short_circuits_on_pending_create() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_find_pending_create");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let rel = catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();

	// Materialized cache is empty until commit.
	assert!(cache_of(&catalog)
		.find_relationship_by_name_at(f.namespace, f.source_table, "owns", CommitVersion(u64::MAX))
		.is_none());

	// But the txn-local lookup sees the pending entry.
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut txn), f.namespace, f.source_table, "owns")
		.unwrap();
	assert_eq!(found.as_ref().map(|r| r.id), Some(rel.id));
}

#[test]
fn admin_txn_find_returns_none_after_pending_drop_even_if_materialized_has_it() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_find_pending_drop");

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
		txn.commit().unwrap();
	}

	// Cache has it.
	assert!(cache_of(&catalog)
		.find_relationship_by_name_at(f.namespace, f.source_table, "owns", CommitVersion(u64::MAX))
		.is_some());

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	catalog.drop_relationship(&mut txn, f.namespace, f.source_table, "owns").unwrap();

	// In-txn lookup must observe the pending delete and return None even though
	// CatalogCache still holds the prior version.
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut txn), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(found.is_none());
}

#[test]
fn query_txn_does_not_see_uncommitted_create() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_find_query_isolation");

	let mut writer = t.begin_admin(IdentityId::system()).unwrap();
	catalog.create_relationship(&mut writer, mk_rel(&f, "owns")).unwrap();

	let mut reader = t.begin_query(IdentityId::system()).unwrap();
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Query(&mut reader), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(found.is_none());

	writer.commit().unwrap();
	drop(reader);

	let mut reader2 = t.begin_query(IdentityId::system()).unwrap();
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Query(&mut reader2), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(found.is_some());
}

#[test]
fn one_txn_finds_its_pending_create_and_not_its_pending_drop() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_find_create_and_drop");

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
		txn.commit().unwrap();
	}

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	catalog.create_relationship(&mut txn, mk_rel(&f, "manages")).unwrap();
	catalog.drop_relationship(&mut txn, f.namespace, f.source_table, "owns").unwrap();

	let mut found = |name| {
		catalog.find_relationship_by_name(&mut Transaction::Admin(&mut txn), f.namespace, f.source_table, name)
			.unwrap()
			.map(|relationship| relationship.name)
	};
	assert_eq!(found("manages").as_deref(), Some("manages"));
	assert_eq!(found("owns"), None);
}

#[test]
fn query_txn_finds_every_relationship_of_one_table() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_find_two");

	{
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
		catalog.create_relationship(&mut txn, mk_rel(&f, "manages")).unwrap();
		txn.commit().unwrap();
	}

	let mut q = t.begin_query(IdentityId::system()).unwrap();
	for name in ["owns", "manages"] {
		let found = catalog
			.find_relationship_by_name(&mut Transaction::Query(&mut q), f.namespace, f.source_table, name)
			.unwrap();
		assert_eq!(found.map(|relationship| relationship.name).as_deref(), Some(name));
	}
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
