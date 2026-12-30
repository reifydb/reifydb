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

	// Set up sample sales data
	db.admin_as_root("create namespace sales", Params::None).unwrap();
	db.admin_as_root(
		r#"
		create table sales::transactions {
			id: int32,
			product: utf8,
			category: utf8,
			quantity: int32,
			price: float64,
			region: utf8,
			month: int16
		}
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		INSERT sales::transactions [
			{ id: 1, product: "Laptop", category: "Electronics", quantity: 2, price: 999.99, region: "North", month: 1 },
			{ id: 2, product: "Mouse", category: "Electronics", quantity: 5, price: 25.99, region: "North", month: 1 },
			{ id: 3, product: "Desk", category: "Furniture", quantity: 1, price: 299.99, region: "South", month: 1 },
			{ id: 4, product: "Chair", category: "Furniture", quantity: 3, price: 149.99, region: "North", month: 2 },
			{ id: 5, product: "Laptop", category: "Electronics", quantity: 1, price: 999.99, region: "South", month: 2 },
			{ id: 6, product: "Monitor", category: "Electronics", quantity: 2, price: 349.99, region: "East", month: 2 },
			{ id: 7, product: "Desk", category: "Furniture", quantity: 2, price: 299.99, region: "East", month: 3 },
			{ id: 8, product: "Mouse", category: "Electronics", quantity: 10, price: 25.99, region: "West", month: 3 },
			{ id: 9, product: "Chair", category: "Furniture", quantity: 4, price: 149.99, region: "West", month: 3 },
			{ id: 10, product: "Laptop", category: "Electronics", quantity: 3, price: 999.99, region: "North", month: 3 }
		]
		"#,
		Params::None,
	)
	.unwrap();

	// Example 1: Simple average
	info!("Example 1: Calculate average price by product");
	log_query(
		r#"from sales::transactions
aggregate {math::avg(price)} by {product}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from sales::transactions
			aggregate {math::avg(price)} by {product}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 2: Group by with average
	info!("\nExample 2: Average price by category");
	log_query(
		r#"from sales::transactions
aggregate {math::avg(price)} by {category}
sort {category}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from sales::transactions
			aggregate {math::avg(price)} by {category}
			sort {category}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 3: Multiple aggregations
	info!("\nExample 3: Multiple aggregations by region");
	log_query(
		r#"from sales::transactions
aggregate { math::avg(price), math::sum(quantity), math::count(id) } by {region}
sort {region}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from sales::transactions
			aggregate { math::avg(price), math::sum(quantity), math::count(id) } by {region}
			sort {region}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 4: Aggregate with filter
	info!("\nExample 4: Average price for Electronics only");
	log_query(
		r#"from sales::transactions
filter category == "Electronics"
aggregate { math::avg(price), math::sum(quantity) } by {product}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from sales::transactions
			filter category == "Electronics"
			aggregate { math::avg(price), math::sum(quantity) } by {product}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 5: Count aggregation
	info!("\nExample 5: Count transactions by month");
	log_query(
		r#"
from sales::transactions
aggregate {math::count(id)} by {month}
sort {month}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from sales::transactions
			aggregate {math::count(id)} by {month}
			sort {month}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 6: Sum aggregation
	info!("\nExample 6: Total revenue (price * quantity) by category");
	log_query(
		r#"from sales::transactions
map { category, revenue: price * quantity }
aggregate {math::sum(revenue)} by {category}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from sales::transactions
			map { category, revenue: price * quantity }
			aggregate {math::sum(revenue)} by {category}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 7: Group by multiple columns
	info!("\nExample 7: Aggregate by category and region");
	log_query(
		r#"
from sales::transactions
aggregate { math::sum(quantity), math::avg(price) } by { category, region }
sort { category, region }"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from sales::transactions
			aggregate { math::sum(quantity), math::avg(price) } by { category, region }
			sort { category, region }
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}
}
