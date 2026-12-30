// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{catalog::cache_of, model::common::CommitVersion};
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_handler_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create table demo::audit { kind: utf8 }");
	db.admin("create event demo::order_event { OrderPlaced { id: int32 } }");
	db.admin(
		"create handler demo::on_placed on demo::order_event::OrderPlaced { insert demo::audit [{ kind: \"placed\" }] }",
	);

	let cat = db.catalog();
	let mat = cache_of(&cat);
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let handler = mat.find_handler_by_name_at(ns.id(), "on_placed", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(handler.name, "on_placed");
	assert_eq!(handler.namespace, ns.id());
}
