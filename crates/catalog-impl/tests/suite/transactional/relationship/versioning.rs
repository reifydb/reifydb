// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::relationship::RelationshipToCreate;
use reifydb_catalog_impl::cache_of;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::relationship::{Relationship, RelationshipCardinality},
};
use reifydb_testing::engine::TestEngine;
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

use super::common::SourceFixture;

#[test]
fn rename_does_not_leak_old_name_in_materialized_index() {
	// A rename must drop the old name from the by-name index, otherwise lookups find a stale relationship.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_ver_rename");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let v1_rel = catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
	let v_create = txn.commit().unwrap();

	// Drive a rename directly through the catalog cache (no rename API yet).
	let v2 = CommitVersion(v_create.0 + 1_000_000);
	let renamed = Relationship {
		name: "manages".to_string(),
		..v1_rel.clone()
	};
	cache_of(&catalog).set_relationship(v1_rel.id, v2, Some(renamed.clone()));

	// Old name must no longer resolve at v2.
	assert!(cache_of(&catalog).find_relationship_by_name_at(f.namespace, f.source_table, "owns", v2).is_none());

	// New name resolves at v2.
	let by_new = cache_of(&catalog).find_relationship_by_name_at(f.namespace, f.source_table, "manages", v2);
	assert_eq!(by_new.map(|r| r.id), Some(v1_rel.id));
}

#[test]
fn historical_query_returns_old_version() {
	let t = TestEngine::new();
	let catalog = t.catalog();
	let f = SourceFixture::new(&t, "rel_ver_history");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let v1_rel = catalog.create_relationship(&mut txn, mk_rel(&f, "owns")).unwrap();
	let v_create = txn.commit().unwrap();

	// Pick a v_late far ahead of v_create.
	let v_late = CommitVersion(v_create.0 + 1_000_000);
	let renamed = Relationship {
		name: "manages".to_string(),
		..v1_rel.clone()
	};
	cache_of(&catalog).set_relationship(v1_rel.id, v_late, Some(renamed));

	// At v_create we see the original name.
	let early_view = cache_of(&catalog).find_relationship_at(v1_rel.id, v_create);
	let late_view = cache_of(&catalog).find_relationship_at(v1_rel.id, v_late);

	assert_eq!(early_view.as_ref().map(|r| r.name.as_str()), Some("owns"));
	assert_eq!(late_view.as_ref().map(|r| r.name.as_str()), Some("manages"));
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
