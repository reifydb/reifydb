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

	// Example 1: Basic logical operations
	info!("Example 1: Basic logical operations");
	log_query(
		r#"map {
  and_true: true and true,
  and_false: true and false,
  or_true: true or false,
  or_false: false or false,
  not_true: not true,
  not_false: not false,
  xor_true: true xor false,
  xor_false: true xor true
}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			map {
				and_true: true and true,
				and_false: true and false,
				or_true: true or false,
				or_false: false or false,
				not_true: not true,
				not_false: not false,
				xor_true: true xor false,
				xor_false: true xor true
			}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Set up sample data
	db.admin_as_root("create namespace inventory", Params::None).unwrap();
	db.admin_as_root(
		r#"
		create table inventory::products {
			id: int32,
			name: utf8,
			category: utf8,
			price: float64,
			in_stock: bool,
			on_sale: bool,
			featured: bool,
			min_age: int16
		}
		"#,
		Params::None,
	)
	.unwrap();

	db.command_as_root(
		r#"
		INSERT inventory::products [
			{ id: 1, name: "Toy Car", category: "Toys", price: 15.99, in_stock: true, on_sale: true, featured: false, min_age: 3 },
			{ id: 2, name: "Laptop", category: "Electronics", price: 999.99, in_stock: true, on_sale: false, featured: true, min_age: 0 },
			{ id: 3, name: "Book", category: "Books", price: 12.99, in_stock: false, on_sale: false, featured: false, min_age: 0 },
			{ id: 4, name: "Headphones", category: "Electronics", price: 79.99, in_stock: true, on_sale: true, featured: true, min_age: 0 },
			{ id: 5, name: "Board Game", category: "Toys", price: 35.99, in_stock: true, on_sale: false, featured: false, min_age: 8 },
			{ id: 6, name: "T-Shirt", category: "Clothing", price: 19.99, in_stock: false, on_sale: true, featured: false, min_age: 0 },
			{ id: 7, name: "Smartphone", category: "Electronics", price: 699.99, in_stock: true, on_sale: false, featured: true, min_age: 0 },
			{ id: 8, name: "Puzzle", category: "Toys", price: 24.99, in_stock: true, on_sale: true, featured: false, min_age: 5 }
		]
		"#,
		Params::None,
	)

	.unwrap();

	// Example 2: AND operator in filters
	info!("\nExample 2: AND operator - products in stock AND on sale");
	log_query(
		r#"from inventory::products
filter in_stock == true and on_sale == true"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter in_stock == true and on_sale == true
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 3: OR operator in filters
	info!("\nExample 3: OR operator - featured OR on sale");
	log_query(
		r#"from inventory::products
filter featured == true or on_sale == true"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter featured == true or on_sale == true
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 4: NOT operator
	info!("\nExample 4: NOT operator - products NOT in stock");
	log_query(
		r#"from inventory::products
filter not in_stock"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter not in_stock
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 5: Complex logical expression with parentheses
	info!("\nExample 5: Comptokenize expression - (Electronics OR Toys) AND on_sale");
	log_query(
		r#"from inventory::products
filter (category == "Electronics" or category == "Toys")
   and on_sale == true"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter (category == "Electronics" or category == "Toys") 
			   and on_sale == true
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 6: XOR operator
	info!("\nExample 6: XOR operator - either featured OR on_sale (but not both)");
	log_query(
		r#"from inventory::products
filter featured xor on_sale"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter featured xor on_sale
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 7: Multiple AND conditions
	info!("\nExample 7: Multiple AND conditions");
	log_query(
		r#"from inventory::products
filter category == "Toys" and in_stock == true and price < 30"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter category == "Toys" and in_stock == true and price < 30
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 8: Operator precedence (AND before OR)
	info!("\nExample 8: Operator precedence demonstration");
	info!("Without parentheses (AND has higher precedence):");
	log_query(
		r#"from inventory::products
filter on_sale == true or featured == true and category == "Electronics""#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter on_sale == true or featured == true and category == "Electronics"
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	info!("\nWith parentheses (changing precedence):");
	log_query(
		r#"from inventory::products
filter (on_sale == true or featured == true) and category == "Electronics""#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter (on_sale == true or featured == true) and category == "Electronics"
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 9: Logical operators in computed fields
	info!("\nExample 9: Logical operators in computed fields");
	log_query(
		r#"from inventory::products
map {
  name,
  price,
  available_deal: in_stock and on_sale,
  premium_item: featured or (price > 500),
  limited_offer: not in_stock or not on_sale
}"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			map {
				name,
				price,
				available_deal: in_stock and on_sale,
				premium_item: featured or (price > 500),
				limited_offer: not in_stock or not on_sale
			}
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}

	// Example 10: Complex nested logical expressions
	info!("\nExample 10: Comptokenize nested logical expression");
	log_query(
		r#"from inventory::products
filter ((category == "Toys" and min_age >= 5) or
        (category == "Electronics" and price < 100)) and
        in_stock == true"#,
	);
	for result_set in db
		.query_as_root(
			r#"
			from inventory::products
			filter ((category == "Toys" and min_age >= 5) or
			        (category == "Electronics" and price < 100)) and
			        in_stock == true
			"#,
			Params::None,
		)
		.unwrap()
	{
		info!("{}", result_set);
	}
}
