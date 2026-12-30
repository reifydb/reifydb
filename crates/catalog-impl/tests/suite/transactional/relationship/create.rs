// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::relationship::RelationshipToCreate;
use reifydb_catalog_impl::{bootstrap::load_catalog_cache, cache::CatalogCache, cache_of};
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_model::{common::CommitVersion, interface::catalog::relationship::RelationshipCardinality};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

use super::common::SourceFixture;

#[test]
fn uncommitted_create_is_visible_within_txn() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_create_a");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let rel = catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).expect("create_relationship failed");

	// Visible by name within the same txn
	let by_name = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut txn), f.namespace, f.source_table, "owns")
		.unwrap();
	assert_eq!(by_name.as_ref().map(|r| r.id), Some(rel.id));
}

#[test]
fn rolled_back_create_is_invisible_to_new_txn() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_create_b");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
	txn.rollback().unwrap();

	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut probe), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(found.is_none(), "rolled-back relationship still visible: {:?}", found);
}

#[test]
fn committed_create_is_visible_via_materialized_in_new_txn() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_create_c");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let rel = catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
	txn.commit().unwrap();

	// New txn -> the post-commit interceptor must have populated CatalogCache.
	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	let found = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut probe), f.namespace, f.source_table, "owns")
		.unwrap()
		.expect("relationship missing in new txn");
	assert_eq!(found.id, rel.id);

	// Materialized cache holds the entry directly (not via storage fallback).
	let mat = cache_of(&catalog)
		.find_relationship_by_name_at(f.namespace, f.source_table, "owns", CommitVersion(u64::MAX))
		.expect("relationship missing in catalog cache after commit");
	assert_eq!(mat.id, rel.id);
}

#[test]
fn uncommitted_create_is_isolated_from_concurrent_txn() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_create_d");

	let mut txn1 = t.begin_admin(IdentityId::system()).unwrap();
	catalog.create_relationship(&mut txn1, mk_rel(&f, "owns")).unwrap();

	// Concurrent admin txn must NOT see the uncommitted relationship.
	let mut txn2 = t.begin_admin(IdentityId::system()).unwrap();
	let in_txn2 = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut txn2), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(in_txn2.is_none());

	txn1.commit().unwrap();
	drop(txn2);

	let mut txn3 = t.begin_admin(IdentityId::system()).unwrap();
	let in_txn3 = catalog
		.find_relationship_by_name(&mut Transaction::Admin(&mut txn3), f.namespace, f.source_table, "owns")
		.unwrap();
	assert!(in_txn3.is_some());
}

#[test]
fn restart_recovery_repopulates_materialized_catalog() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_create_e");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let rel = catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
	txn.commit().unwrap();

	// Simulate a restart: fresh CatalogCache, run loader against the same stores.
	let fresh = CatalogCache::new();
	load_catalog_cache(t.inner().multi(), t.inner().single(), &fresh, &t.inner().services().runtime_context)
		.unwrap();

	let by_name = fresh
		.find_relationship_by_name_at(f.namespace, f.source_table, "owns", CommitVersion(u64::MAX))
		.expect("relationship missing in rebuilt CatalogCache");
	assert_eq!(by_name.id, rel.id);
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
