// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{catalog::cache_of, model::common::CommitVersion};
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_authentication_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create user alice");
	db.admin("create authentication method token with { ttl: forever }");
	db.admin("create authentication for alice { method: token; token: 'secret' }");

	let cat = db.catalog();
	let mat = cache_of(&cat);
	let alice = mat.find_identity_by_name_at("alice", CommitVersion(u64::MAX)).unwrap();
	let auths = mat.list_authentications_by_method_at("token", CommitVersion(u64::MAX));
	assert_eq!(auths.len(), 1);
	assert_eq!(auths[0].identity, alice.id);
	assert_eq!(auths[0].method, "token");
}
