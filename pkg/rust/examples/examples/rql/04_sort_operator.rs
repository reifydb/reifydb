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

	// Set up sample data
	db.admin_as_root("create namespace store", Params::None).unwrap();
	db.admin_as_root(
		r#"
		create table store::products {
			id: int32,
			name: utf8,
			category: utf8,
			price: float64,
			stock: int32,
			rating: float32
		}
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		INSERT store::products [
			{ id: 1, name: "Laptop", category: "Electronics", price: 999.99, stock: 15, rating: 4.5 },
			{ id: 2, name: "Mouse", category: "Electronics", price: 25.99, stock: 50, rating: 4.2 },
			{ id: 3, name: "Desk", category: "Furniture", price: 299.99, stock: 8, rating: 4.7 },
			{ id: 4, name: "Chair", category: "Furniture", price: 149.99, stock: 20, rating: 4.3 },
			{ id: 5, name: "Keyboard", category: "Electronics", price: 79.99, stock: 30, rating: 4.6 },
			{ id: 6, name: "Monitor", category: "Electronics", price: 349.99, stock: 12, rating: 4.8 },
			{ id: 7, name: "Lamp", category: "Furniture", price: 45.99, stock: 25, rating: 4.1 },
			{ id: 8, name: "Webcam", category: "Electronics", price: 89.99, stock: 18, rating: 4.4 }
		]
		"#,
		Params::None,
	)
	.unwrap();

	// Example 1: Sort by single column with no direction, which means DESCENDING in RQL.
	info!("Example 1: Sort by price (ascending - default)");
	log_query(
		r#"from store::products
sort {price}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from store::products
			sort {price}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 2: Sort by single column, ascending, which must be stated explicitly.
	info!("\nExample 2: Sort by name (ascending - explicit)");
	log_query(
		r#"from store::products
sort {name:asc}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from store::products
			sort {name:asc}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 3: Sort by single column (descending)
	info!("\nExample 3: Sort by rating (descending)");
	log_query(
		r#"from store::products
sort {rating:desc}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from store::products
			sort {rating:desc}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 4: Sort by multiple columns
	info!("\nExample 4: Sort by category, then by price");
	log_query(
		r#"from store::products
sort { category:asc, price:asc }"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from store::products
			sort { category:asc, price:asc }
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 5: Sort with filter
	info!("\nExample 5: Filter Electronics, then sort by stock descending");
	log_query(
		r#"from store::products
filter category == "Electronics"
sort {stock:desc}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from store::products
			filter category == "Electronics"
			sort {stock:desc}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 6: Sort inline data
	info!("\nExample 6: Sort inline data by score");
	log_query(
		r#"from [
  { name: "Alice", score: 85 },
  { name: "Bob", score: 92 },
  { name: "Carol", score: 78 },
  { name: "Dave", score: 95 }
]
sort {score:desc}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from [
				{ name: "Alice", score: 85 },
				{ name: "Bob", score: 92 },
				{ name: "Carol", score: 78 },
				{ name: "Dave", score: 95 }
			]
			sort {score:desc}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 7: Sort with map (projection)
	info!("\nExample 7: Project specific columns, then sort");
	log_query(
		r#"from store::products
map { name, price, rating }
sort {rating:desc}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from store::products
			map { name, price, rating }
			sort {rating:desc}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 8: Complex sort with mixed directions
	info!("\nExample 8: Sort by category ascending, then rating descending");
	log_query(
		r#"from store::products
sort { category:asc, rating:desc }"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from store::products
			sort { category:asc, rating:desc }
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 9: Sort numeric data
	info!("\nExample 9: Sort by id to show original insertion order");
	log_query(
		r#"from store::products
sort {id:asc}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from store::products
			sort {id:asc}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}
}
