// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use reifydb::{Database, Params, ResultSet, Value};
use tracing::info;

pub fn log_query(query: &str) {
	info!("Query:");
	let formatted_query = query.lines().collect::<Vec<_>>().join("\n");
	info!("{}", formatted_query);
}

/// Runs a statement that may modify state, logging the RQL and every returned result set.
pub fn command(db: &Database, rql: &str) -> Vec<ResultSet> {
	log_query(rql);
	let result_sets = db.command_as_root(rql, Params::None).unwrap();
	for result_set in &result_sets {
		info!("{}", result_set);
	}
	result_sets
}

/// Runs a read-only statement, logging the RQL and every returned result set.
pub fn query(db: &Database, rql: &str) -> Vec<ResultSet> {
	log_query(rql);
	let result_sets = db.query_as_root(rql, Params::None).unwrap();
	for result_set in &result_sets {
		info!("{}", result_set);
	}
	result_sets
}

/// Every value of one column of the first result set, empty when the statement returned no rows.
pub fn column(result_sets: &[ResultSet], name: &str) -> Vec<Value> {
	let Some(result_set) = result_sets.first() else {
		return Vec::new();
	};
	let column = result_set.column(name).unwrap_or_else(|| {
		panic!(
			"result has no column {name}, got {:?}",
			result_set.layout.columns().iter().map(|column| column.name.clone()).collect::<Vec<_>>()
		)
	});
	column.collect()
}

pub fn utf8_column(result_sets: &[ResultSet], name: &str) -> Vec<String> {
	column(result_sets, name)
		.into_iter()
		.map(|v| match v {
			Value::Utf8(s) => s,
			other => panic!("column {name} must be Utf8, got {other:?}"),
		})
		.collect()
}

pub fn uint64_column(result_sets: &[ResultSet], name: &str) -> Vec<u64> {
	column(result_sets, name)
		.into_iter()
		.map(|v| match v {
			Value::Uint64(n) => n,
			other => panic!("column {name} must be Uint64, got {other:?}"),
		})
		.collect()
}

/// Two namespaces covering every exportable object kind except `Queue`, with a dictionary-backed
/// and an enum-typed column on `shop::products` so the examples can show dependency closure.
pub fn seed_demo(db: &Database) {
	db.admin_as_root(
		r#"
		create namespace shop;
		create enum shop::status { Active, Inactive };
		create dictionary shop::tokens for utf8 as uint32;
		create table shop::products {
			id: int32,
			name: utf8,
			sym: utf8 with { dictionary: shop::tokens },
			state: shop::status
		};
		create namespace metrics;
		create series metrics::events { ts: datetime, v: int32 } with { key: ts, precision: millisecond };
		create ringbuffer metrics::recent { id: int32, msg: utf8 } with { capacity: 3 };
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		insert shop::products [
			{ id: 1, name: 'Laptop', sym: 'LPT', state: 'active' },
			{ id: 2, name: 'Mouse', sym: 'MSE', state: 'active' },
			{ id: 3, name: 'Keyboard', sym: 'KBD', state: 'inactive' }
		];
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		insert metrics::events [
			{ ts: @2024-01-01T00:00:00Z, v: 10 },
			{ ts: @2024-01-01T00:00:01Z, v: 20 },
			{ ts: @2024-01-01T00:00:02Z, v: 30 }
		];
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		insert metrics::recent [
			{ id: 1, msg: 'a' },
			{ id: 2, msg: 'b' },
			{ id: 3, msg: 'c' },
			{ id: 4, msg: 'd' }
		];
		"#,
		Params::None,
	)
	.unwrap();
}
