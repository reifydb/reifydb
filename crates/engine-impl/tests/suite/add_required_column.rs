// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::{error::Diagnostic, params::Params, value::identity::IdentityId};

const ADD_REQUIRED: &str = "ALTER TABLE s::t ADD COLUMN age: int32";

fn engine(partitioned: bool) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");
	let partition = if partitioned {
		" WITH { partition: { by: { pool } } }"
	} else {
		""
	};
	t.admin(&format!("CREATE TABLE s::t {{ id: int32, pool: utf8 }}{partition}"));
	t
}

fn error(t: &TestEngine, rql: &str) -> Box<Diagnostic> {
	let r = t.inner().admin_as(TestEngine::identity(), rql, Params::None);
	r.error.unwrap_or_else(|| panic!("{rql} must be an error, got {:?}", r.result_sets)).0
}

fn columns(t: &TestEngine) -> usize {
	t.query("FROM s::t MAP { id }");
	TestEngine::row_count(&t.query("FROM system::columns FILTER { name == 'age' }"))
}

#[test]
fn a_required_column_is_refused_while_the_table_holds_a_row() {
	// Accepting it leaves none in a column that promises a value, on both row layouts.
	for partitioned in [false, true] {
		let t = engine(partitioned);
		t.command("INSERT s::t [{ id: 1, pool: 'a' }]");

		let diagnostic = error(&t, ADD_REQUIRED);

		assert_eq!(diagnostic.code, "CA_151", "partitioned {partitioned}: {diagnostic:?}");
		assert!(
			diagnostic.message.contains("`age`") && diagnostic.message.contains("`s::t`"),
			"{diagnostic:?}"
		);
		assert_eq!(diagnostic.help.as_deref(), Some("declare the column as Option(Int32)"));
		assert_eq!(columns(&t), 0, "a refused column must not reach the catalog");
		t.command("INSERT s::t [{ id: 2, pool: 'b' }]");
		assert_eq!(TestEngine::row_count(&t.query("FROM s::t")), 2);
	}
}

#[test]
fn an_auto_increment_column_is_refused_while_the_table_holds_a_row() {
	// The sequence only numbers new rows, so the old ones would hold none in a required column.
	let t = engine(false);
	t.command("INSERT s::t [{ id: 1, pool: 'a' }]");

	let diagnostic = error(&t, "ALTER TABLE s::t ADD COLUMN age: int64 WITH { auto_increment }");

	assert_eq!(diagnostic.code, "CA_151", "{diagnostic:?}");
}

#[test]
fn a_row_written_earlier_in_the_same_request_counts() {
	// The check must see uncommitted rows, otherwise one request commits a required column holding none.
	let t = engine(false);

	let diagnostic = error(&t, &format!("INSERT s::t [{{ id: 1, pool: 'a' }}]; {ADD_REQUIRED}"));

	assert_eq!(diagnostic.code, "CA_151", "{diagnostic:?}");
	assert_eq!(TestEngine::row_count(&t.query("FROM s::t")), 0);
}

#[test]
fn a_row_committed_while_the_column_is_being_added_never_ends_up_without_a_value() {
	// The emptiness check must conflict with a concurrent insert, otherwise both commit and the row holds none.
	for partitioned in [false, true] {
		let t = engine(partitioned);
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		let altered = txn.rql(ADD_REQUIRED, Params::None);
		assert!(altered.error.is_none(), "the table is empty: {:?}", altered.error);

		t.command("INSERT s::t [{ id: 1, pool: 'a' }]");

		assert!(txn.commit().is_err(), "partitioned {partitioned}: the alter must lose to the insert");
		assert_eq!(columns(&t), 0);
	}
}

#[test]
fn a_required_column_is_added_to_a_table_without_rows() {
	// Only live rows matter, so a table emptied by a delete must take the column like a new one.
	for partitioned in [false, true] {
		for emptied in [false, true] {
			let t = engine(partitioned);
			if emptied {
				t.command("INSERT s::t [{ id: 1, pool: 'a' }]");
				t.command("DELETE s::t FILTER { id == 1 }");
			}

			t.admin(ADD_REQUIRED);

			t.command("INSERT s::t [{ id: 2, pool: 'a', age: 7 }]");
			assert_eq!(TestEngine::row_count(&t.query("FROM s::t FILTER { age == 7 }")), 1);
		}
	}
}

#[test]
fn an_optional_column_is_added_to_a_table_with_rows() {
	// The refusal must not reach a column that may hold none.
	let t = engine(false);
	t.command("INSERT s::t [{ id: 1, pool: 'a' }]");

	t.admin("ALTER TABLE s::t ADD COLUMN age: Option(int32)");

	assert_eq!(columns(&t), 1);
}

#[test]
fn a_taken_name_is_reported_before_the_rows() {
	// Advice to use Option would be wrong for a name that can never be added.
	let t = engine(false);
	t.command("INSERT s::t [{ id: 1, pool: 'a' }]");

	let diagnostic = error(&t, "ALTER TABLE s::t ADD COLUMN pool: int32");

	assert_eq!(diagnostic.code, "CA_107", "{diagnostic:?}");
}
