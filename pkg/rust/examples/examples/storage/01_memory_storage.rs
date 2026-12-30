// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb::{Params, embedded};
use reifydb_examples::log_query;
use tracing::info;

fn main() {
	info!("=== Memory Storage Example ===\n");

	// Create an in-memory database
	info!("Creating in-memory database...");
	let db = embedded::memory().build().unwrap();
	info!("✓ Database created and started\n");

	// Create a namespace
	info!("Creating namespace 'app'...");
	let result = db.admin_as_root("create namespace app", Params::None).unwrap();
	for result_set in result {
		info!("{}", result_set);
	}
	info!("✓ Namespace created\n");

	// Create a table
	info!("Creating table 'users'...");
	let result = db
		.admin_as_root(
			r#"
		create table app::users {
			id: int32,
			name: utf8,
			email: utf8,
			active: bool
		}
		"#,
			Params::None,
		)
		.unwrap();
	for result_set in result {
		info!("{}", result_set);
	}
	info!("✓ Table created\n");

	// Insert data
	info!("Inserting data...");
	log_query(
		r#"INSERT app::users [
  { id: 1, name: "Alice", email: "alice@example.com", active: true },
  { id: 2, name: "Bob", email: "bob@example.com", active: false },
  { id: 3, name: "Charlie", email: "charlie@example.com", active: true }
]"#,
	);

	let result = db
		.command_as_root(
			r#"
		INSERT app::users [
			{ id: 1, name: "Alice", email: "alice@example.com", active: true },
			{ id: 2, name: "Bob", email: "bob@example.com", active: false },
			{ id: 3, name: "Charlie", email: "charlie@example.com", active: true }
		]
		"#,
			Params::None,
		)
		.unwrap();
	for result_set in result {
		info!("{}", result_set);
	}
	info!("✓ Data inserted\n");

	// Query all data
	info!("Querying all users:");
	log_query("from app::users");

	for result_set in db.query_as_root("from app::users", Params::None).unwrap() {
		info!("{}", result_set);
	}

	// Query with filter
	info!("\nQuerying active users:");
	log_query("from app::users filter active == true");

	for result_set in db.query_as_root("from app::users filter active == true", Params::None).unwrap() {
		info!("{}", result_set);
	}

	// Add more data
	info!("\nAdding another user:");
	log_query(r#"INSERT app::users [{ id: 4, name: "Diana", email: "diana@example.com", active: true }]"#);

	let result = db
		.command_as_root(
			r#"
		INSERT app::users [{ id: 4, name: "Diana", email: "diana@example.com", active: true }]
		"#,
			Params::None,
		)
		.unwrap();
	for result_set in result {
		info!("{}", result_set);
	}
	info!("✓ User added\n");

	// Query updated data
	info!("Querying all users after update:");
	log_query("from app::users sort id");

	for result_set in db.query_as_root("from app::users sort id", Params::None).unwrap() {
		info!("{}", result_set);
	}
}
