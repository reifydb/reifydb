// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb::{Params, embedded};
use reifydb_examples::log_query;
use tracing::info;

fn main() {
	// Create and start an in-memory database
	let db = embedded::memory().build().unwrap();

	// Example 1: Basic take operation
	info!("Example 1: Take first 3 rows from inline data");
	log_query(
		r#"from [
  { id: 1, value: "first" },
  { id: 2, value: "second" },
  { id: 3, value: "third" },
  { id: 4, value: "fourth" },
  { id: 5, value: "fifth" }
]
take 3"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from [
				{ id: 1, value: "first" },
				{ id: 2, value: "second" },
				{ id: 3, value: "third" },
				{ id: 4, value: "fourth" },
				{ id: 5, value: "fifth" }
			]
			take 3
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Set up table data for more examples
	db.admin_as_root("create namespace demo", Params::None).unwrap();
	db.admin_as_root(
		r#"
		create table demo::events {
			id: int32,
			event_type: utf8,
			timestamp: int64,
			severity: utf8,
			message: utf8
		}
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		INSERT demo::events [
			{ id: 1, event_type: "ERROR", timestamp: 1000, severity: "HIGH", message: "Database connection failed" },
			{ id: 2, event_type: "INFO", timestamp: 1001, severity: "LOW", message: "User logged in" },
			{ id: 3, event_type: "WARNING", timestamp: 1002, severity: "MEDIUM", message: "Memory usage high" },
			{ id: 4, event_type: "ERROR", timestamp: 1003, severity: "HIGH", message: "Request timeout" },
			{ id: 5, event_type: "INFO", timestamp: 1004, severity: "LOW", message: "Cache cleared" },
			{ id: 6, event_type: "ERROR", timestamp: 1005, severity: "CRITICAL", message: "System crash detected" },
			{ id: 7, event_type: "WARNING", timestamp: 1006, severity: "MEDIUM", message: "Disk space low" },
			{ id: 8, event_type: "INFO", timestamp: 1007, severity: "LOW", message: "Backup completed" },
			{ id: 9, event_type: "ERROR", timestamp: 1008, severity: "HIGH", message: "Authentication failed" },
			{ id: 10, event_type: "INFO", timestamp: 1009, severity: "LOW", message: "Service started" }
		]
		"#,
		Params::None,
	)
	.unwrap();

	// Example 2: Take from a table
	info!("\nExample 2: Take first 5 events from table");
	log_query(r#"from demo::events take 5"#);
	for result_set in db
		.query_as_root(
			r#"
			from demo::events
			take 5
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 3: Take with filter
	info!("\nExample 3: Filter ERROR events, then take first 2");
	log_query(
		r#"from demo::events
filter event_type == "ERROR"
take 2"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from demo::events
			filter event_type == "ERROR"
			take 2
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 4: Sort then take (top-N pattern)
	info!("\nExample 4: Get 3 most recent events (sort by timestamp desc, take 3)");
	log_query(
		r#"from demo::events
sort {timestamp:desc}
take 3"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from demo::events
			sort {timestamp:desc}
			take 3
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 5: Take with projection
	info!("\nExample 5: Project specific columns, then take");
	log_query(
		r#"from demo::events
map { event_type, severity, message }
take 4"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from demo::events
			map { event_type, severity, message }
			take 4
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 6: Complex pipeline with take
	info!("\nExample 6: Comptokenize pipeline - filter high severity, sort, take top 3");
	log_query(
		r#"from demo::events
filter severity == "HIGH" or severity == "CRITICAL"
sort {timestamp:desc}
map { id, event_type, severity, message }
take 3"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from demo::events
			filter severity == "HIGH" or severity == "CRITICAL"
			sort {timestamp:desc}
			map { id, event_type, severity, message }
			take 3
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 7: Take 1 (getting a single row)
	info!("\nExample 7: Take single encoded (take 1)");
	log_query(
		r#"from demo::events
filter severity == "CRITICAL"
take 1"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from demo::events
			filter severity == "CRITICAL"
			take 1
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 8: Take with no matching results
	info!("\nExample 8: Take when filter returns no results");
	log_query(
		r#"from demo::events
filter severity == "UNKNOWN"
take 5"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from demo::events
			filter severity == "UNKNOWN"
			take 5
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}
}
