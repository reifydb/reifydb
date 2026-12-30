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

	// Example 1: Standalone EXTEND with constants (creates a single-row result set)
	info!("Example 1: Standalone EXTEND with constants");
	log_query(r#"extend { total: 42, tax: 3.14 }"#);

	for result_set in db.query_as_root(r#"extend { total: 42, tax: 3.14 }"#, Params::None).unwrap() {
		info!("{}", result_set);
	}

	// Example 2: Standalone EXTEND with single expression
	info!("\nExample 2: Standalone EXTEND with computed value");
	log_query(r#"extend {result: 100 + 23}"#);

	for result_set in db.query_as_root(r#"extend {result: 100 + 23}"#, Params::None).unwrap() {
		info!("{}", result_set);
	}

	// Example 3: EXTEND with inline data to add computed columns
	info!("\nExample 3: EXTEND with existing result set (inline data)");
	log_query(
		r#"from [{ name: "Alice", price: 100 }]
extend { total: price * 1.1, tax: price * 0.1 }"#,
	);

	for result_set in db
		.query_as_root(
			r#"
		from [{ name: "Alice", price: 100 }]
		extend { total: price * 1.1, tax: price * 0.1 }
		"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 4: EXTEND with multiple rows
	info!("\nExample 4: EXTEND with multiple rows");
	log_query(
		r#"from [{ value: 10 }, { value: 20 }]
extend {result: value * 2}"#,
	);

	for result_set in db
		.query_as_root(
			r#"
		from [{ value: 10 }, { value: 20 }]
		extend {result: value * 2}
		"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 5: Compare EXTEND vs MAP behavior
	info!("\nExample 5: EXTEND vs MAP - column preservation");
	log_query(
		r#"from [{ id: 1, name: "Bob", age: 25 }]
extend {category: age > 30}"#,
	);

	for result_set in db
		.query_as_root(
			r#"
		from [{ id: 1, name: "Bob", age: 25 }]
		extend {category: age > 30}
		"#,
			Params::None,
		)
		.unwrap()
	{
		info!("EXTEND result (preserves all original columns):");
		info!("{}", result_set);
	}

	log_query(
		r#"from [{ id: 1, name: "Bob", age: 25 }]
map { name, category: age > 30 }"#,
	);

	for result_set in db
		.query_as_root(
			r#"
		from [{ id: 1, name: "Bob", age: 25 }]
		map { name, category: age > 30 }
		"#,
			Params::None,
		)
		.unwrap()
	{
		info!("MAP result (only selected columns):");
		info!("{}", result_set);
	}

	// Example 6: EXTEND with complex calculations
	info!("\nExample 6: EXTEND with complex calculations");
	log_query(
		r#"from [
  { product: "Widget", price: 100, quantity: 5 },
  { product: "Gadget", price: 200, quantity: 3 }
]
extend {
  subtotal: price * quantity,
  tax: price * quantity * 0.1,
  total: price * quantity * 1.1
}"#,
	);

	for result_set in db
		.query_as_root(
			r#"
		from [
		  { product: "Widget", price: 100, quantity: 5 },
		  { product: "Gadget", price: 200, quantity: 3 }
		]
		extend {
		  subtotal: price * quantity,
		  tax: price * quantity * 0.1,
		  total: price * quantity * 1.1
		}
		"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}
}
