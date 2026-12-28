// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{db::TestDb, prelude::*};

const PICK_ON_A_MISSING_COLUMN: &str = "CREATE DEFERRED VIEW app::v { a: int32, b: int32, s_e: int32 } AS { FROM app::t INNER JOIN { FROM app::w } AS s USING (a, s.a) WITH { emit: false, latest: { no_such } } }";

fn make_db() -> TestDb {
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { a: int32, b: int32 }");
	db.admin("CREATE TABLE app::w { a: int32, e: int32 }");
	db
}

#[test]
fn a_join_pick_on_a_column_an_aggregate_right_side_lacks_is_refused_at_create() {
	// A view accepted with this name would be poisoned by its first row.
	let db = make_db();
	let error = db
		.try_admin(
			"CREATE DEFERRED VIEW app::v { a: int32, b: int32, s_n: int64 } AS { FROM app::t INNER JOIN { FROM app::w | aggregate { n: math::count(e) } by { a } } AS s USING (a, s.a) WITH { emit: false, latest: { no_such } } }",
		)
		.expect_err("latest orders by no_such, which the aggregate does not deliver, so creating the view must fail");
	let rendered = format!("{error:?}");
	assert!(
		rendered.contains("JOIN_003") && rendered.contains("no_such"),
		"the refusal must name the pick column, got: {rendered}"
	);
}

#[test]
fn a_join_pick_on_a_column_the_right_side_lacks_is_refused_at_create() {
	// The right side's columns are known at create, so an unknown pick column must never panic a flow step.
	let db = make_db();
	match db.try_admin(PICK_ON_A_MISSING_COLUMN) {
		Err(err) => {
			let rendered = format!("{err:?}");
			assert!(rendered.contains("no_such"), "the refusal must name the pick column, got {rendered}");
		}
		Ok(_) => panic!("latest orders by no_such, which app::w does not have, so creating the view must fail"),
	}
}
