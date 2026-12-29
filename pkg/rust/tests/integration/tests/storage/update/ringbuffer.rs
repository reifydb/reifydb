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
fn test_update_returning_post_image() {
	// The post-image is the value the update wrote, not the value it replaced.
	let db = plain();
	db.command(r#"insert test::rb [{ id: 1, status: "old" }]"#);

	let result_sets =
		db.command(r#"update test::rb { status: "new" } filter { id == 1 } returning { id, status }"#);
	let f = &result_sets[0];

	assert_eq!(f.row_count(), 1);
	assert_eq!(f.get::<String>("status", 0).unwrap().unwrap(), "new");
}

#[test]
fn test_update_returning_pre_image() {
	// The whole point of pre_: the caller learns what the row held before its own
	// write without a second read, so check-then-write stays one statement.
	let db = plain();
	db.command(r#"insert test::rb [{ id: 1, status: "old" }]"#);

	let result_sets =
		db.command(r#"update test::rb { status: "new" } filter { id == 1 } returning { pre_status, status }"#);
	let f = &result_sets[0];

	assert_eq!(f.row_count(), 1);
	assert_eq!(f.get::<String>("pre_status", 0).unwrap().unwrap(), "old");
	assert_eq!(f.get::<String>("status", 0).unwrap().unwrap(), "new");
}

#[test]
fn test_update_returning_pre_prefixed_column_is_the_stored_column() {
	// Three answers are possible here and only one is right: the stored column's
	// post value "b", not its pre value "a", and not the pre-image of status "old".
	let db = colliding();
	db.command(r#"insert test::rb [{ id: 1, status: "old", pre_status: "a" }]"#);

	let result_sets = db.command(
		r#"update test::rb { status: "new", pre_status: "b" } filter { id == 1 } returning { pre_status }"#,
	);
	let f = &result_sets[0];

	assert_eq!(f.row_count(), 1);
	assert_eq!(f.get::<String>("pre_status", 0).unwrap().unwrap(), "b");
}
