// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb::{Params, embedded};
use reifydb_examples::log_query;
use tracing::info;

fn main() {
	// Create an in-memory database
	let db = embedded::memory().build().unwrap();

	// Create a namespace to organize our tables
	info!("Creating namespace...");
	log_query("create namespace company");
	db.admin_as_root(
		r#"
		create namespace company;
		"#,
		Params::None,
	)
	.unwrap();

	// Create a table with various data types
	info!("Creating employees table...");
	log_query(
		r#"create table company::employees {
    id: int32,
    name: utf8,
    age: int8,
    salary: float64,
    is_active: bool,
    department: utf8
}"#,
	);
	db.admin_as_root(
		r#"
		create table company::employees {
			id: int32,
			name: utf8,
			age: int8,
			salary: float64,
			is_active: bool,
			department: utf8
		};
		"#,
		Params::None,
	)
	.unwrap();

	// Insert some initial data
	info!("Inserting employees...");
	log_query(
		r#"INSERT company::employees [
    { id: 1, name: "Alice Johnson", age: 28, salary: 75000.0, is_active: true, department: "Engineering" },
    { id: 2, name: "Bob Smith", age: 35, salary: 85000.0, is_active: true, department: "Sales" },
    { id: 3, name: "Charlie Bframen", age: 42, salary: 95000.0, is_active: true, department: "Engineering" },
    { id: 4, name: "Diana Prince", age: 31, salary: 72000.0, is_active: false, department: "HR" },
    { id: 5, name: "Eve Adams", age: 26, salary: 68000.0, is_active: true, department: "Marketing" }
]"#,
	);
	db.command_as_root(
		r#"
		INSERT company::employees [
			{ id: 1, name: "Alice Johnson", age: 28, salary: 75000.0, is_active: true, department: "Engineering" },
			{ id: 2, name: "Bob Smith", age: 35, salary: 85000.0, is_active: true, department: "Sales" },
			{ id: 3, name: "Charlie Bframen", age: 42, salary: 95000.0, is_active: true, department: "Engineering" },
			{ id: 4, name: "Diana Prince", age: 31, salary: 72000.0, is_active: false, department: "HR" },
			{ id: 5, name: "Eve Adams", age: 26, salary: 68000.0, is_active: true, department: "Marketing" }
		];
		"#,
		Params::None,
	)
	.unwrap();

	// Query all employees
	log_query("from company::employees");
	let results = db
		.query_as_root(
			r#"
			from company::employees
			"#,
			Params::None,
		)
		.unwrap();

	for result_set in results {
		info!("{}", result_set);
	}

	// Query with filter - find active employees in Engineering
	log_query(r#"from company::employees filter { is_active == true and department == "Engineering" }"#);
	let results = db
		.query_as_root(
			r#"
			from company::employees
			filter { is_active == true and department == "Engineering" }
			"#,
			Params::None,
		)
		.unwrap();

	for result_set in results {
		info!("{}", result_set);
	}

	// Update operation - give everyone in Engineering a raise
	info!("Giving Engineering department a 10% raise...");
	log_query(r#"UPDATE company::employees { salary: salary * 1.1 } FILTER department == "Engineering""#);
	db.command_as_root(
		r#"
		UPDATE company::employees { salary: salary * 1.1 } FILTER department == "Engineering";
		"#,
		Params::None,
	)
	.unwrap();

	// Query to see the updated salaries
	log_query(r#"from company::employees filter { department == "Engineering" }"#);
	let results = db
		.query_as_root(
			r#"
			from company::employees
			filter { department == "Engineering" }
			"#,
			Params::None,
		)
		.unwrap();

	for result_set in results {
		info!("{}", result_set);
	}

	// Delete operation - remove inactive employees
	info!("Removing inactive employees...");
	log_query(r#"DELETE company::employees FILTER is_active == false"#);
	db.command_as_root(
		r#"
		DELETE company::employees FILTER is_active == false;
		"#,
		Params::None,
	)
	.unwrap();

	// Final query - show remaining employees
	log_query("from company::employees");
	let results = db
		.query_as_root(
			r#"
			from company::employees
			"#,
			Params::None,
		)
		.unwrap();

	for result_set in results {
		info!("{}", result_set);
	}

	// Query with different filter - high earners
	log_query("from company::employees filter { salary > 80000 }");
	let results = db
		.query_as_root(
			r#"
			from company::employees
			filter { salary > 80000 }
			"#,
			Params::None,
		)
		.unwrap();

	for result_set in results {
		info!("{}", result_set);
	}
}
