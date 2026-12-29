// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{db::TestDb, prelude::*};

fn plain() -> TestDb {
	let db = TestDb::builder().running_clock().memory();
	db.admin("create namespace test");
	db.admin("create ringbuffer test::rb { id: int32, status: utf8 } with { capacity: 10 }");
	db
}

fn colliding() -> TestDb {
	let db = TestDb::builder().running_clock().memory();
	db.admin("create namespace test");
	db.admin("create ringbuffer test::rb { id: int32, status: utf8, pre_status: utf8 } with { capacity: 10 }");
	db
}

#[test]
fn test_delete_returning_post_image() {
	// A delete reports the row it removed, and the row must really be gone.
	let db = plain();
	db.command(r#"insert test::rb [{ id: 1, status: "old" }]"#);

	let result_sets = db.command(r#"delete test::rb filter { id == 1 } returning { id, status }"#);
	let f = &result_sets[0];

	assert_eq!(f.row_count(), 1);
	assert_eq!(f.get::<String>("status", 0).unwrap().unwrap(), "old");

	let result_sets = db.query("from test::rb");
	assert_eq!(result_sets[0].row_count(), 0);
}

#[test]
fn test_delete_returning_pre_image_equals_post_image() {
	// A delete writes nothing, so the pre-image and the returned row are the same
	// value. pre_ must still resolve rather than silently yielding none.
	let db = plain();
	db.command(r#"insert test::rb [{ id: 1, status: "old" }]"#);

	let result_sets = db.command(r#"delete test::rb filter { id == 1 } returning { pre_status, status }"#);
	let f = &result_sets[0];

	assert_eq!(f.row_count(), 1);
	assert_eq!(f.get::<String>("pre_status", 0).unwrap().unwrap(), "old");
	assert_eq!(f.get::<String>("status", 0).unwrap().unwrap(), "old");
}

#[test]
fn test_delete_returning_pre_prefixed_column_is_the_stored_column() {
	// The stored column wins even where the pre-image would give the same answer,
	// so the rule cannot be satisfied by accident.
	let db = colliding();
	db.command(r#"insert test::rb [{ id: 1, status: "old", pre_status: "a" }]"#);

	let result_sets = db.command(r#"delete test::rb filter { id == 1 } returning { pre_status }"#);
	let f = &result_sets[0];

	assert_eq!(f.row_count(), 1);
	assert_eq!(f.get::<String>("pre_status", 0).unwrap().unwrap(), "a");
}
