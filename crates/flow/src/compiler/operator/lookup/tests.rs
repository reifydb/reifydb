// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{id::object::TableId, partition::PartitionColumn};
use reifydb_rql_expression::{
	binary::{AndExpression, EqExpression},
	constant::AccessObjectExpression,
	identifier::ColumnIdentifier,
	reference::ColumnExpression,
};

use super::*;

fn left_column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("l")),
		name: Fragment::internal(name),
	}))
}

fn right_column(alias: &str, name: &str) -> Expression {
	Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Alias(Fragment::internal(alias)),
			name: Fragment::internal(name),
		},
	})
}

fn using(pairs: &[(Expression, Expression)]) -> Vec<Expression> {
	let equals = pairs.iter().map(|(left, right)| {
		Expression::Equal(EqExpression {
			left: Box::new(left.clone()),
			right: Box::new(right.clone()),
			fragment: Fragment::None,
		})
	});
	let combined = equals
		.reduce(|acc, expr| {
			Expression::And(AndExpression {
				left: Box::new(acc),
				right: Box::new(expr),
				fragment: Fragment::None,
			})
		})
		.expect("a using clause has at least one pair");
	vec![combined]
}

fn pool(partition_by: &[&str]) -> LookupRight {
	LookupRight {
		object: LookupObject::Table(TableId::persistent(1)),
		name: "pool".to_string(),
		fragment: Fragment::None,
		partition_by: partition_by.iter().map(|column| PartitionColumn::stored(*column)).collect(),
	}
}

fn order(on: &[Expression], right: &LookupRight) -> Result<Vec<Expression>, ValueError> {
	let (left_keys, right_keys) = extract_join_keys(on);
	order_left_keys(left_keys, &right_keys, "info", right)
}

fn code(result: Result<Vec<Expression>, ValueError>) -> String {
	result.expect_err("the shape must be rejected").diagnostic().code
}

#[test]
fn using_pairs_written_out_of_partition_order_are_reordered_to_it() {
	let on = using(&[
		(left_column("pair_l"), right_column("info", "pair")),
		(left_column("pool_l"), right_column("info", "pool")),
	]);

	let left = order(&on, &pool(&["pool", "pair"])).expect("the using columns are the partition columns");

	assert_eq!(left, vec![left_column("pool_l"), left_column("pair_l")]);
}

#[test]
fn a_using_clause_missing_a_partition_column_is_rejected_with_lookup_002() {
	let on = using(&[(left_column("pool_l"), right_column("info", "pool"))]);

	assert_eq!(code(order(&on, &pool(&["pool", "pair"]))), "LOOKUP_002");
}

#[test]
fn a_using_column_outside_the_partition_is_rejected_with_lookup_002() {
	let on = using(&[
		(left_column("pool_l"), right_column("info", "pool")),
		(left_column("pair_l"), right_column("info", "pair")),
	]);

	assert_eq!(code(order(&on, &pool(&["pool"]))), "LOOKUP_002");
}

#[test]
fn a_partition_column_named_twice_is_rejected_with_lookup_002() {
	let on = using(&[
		(left_column("pool_l"), right_column("info", "pool")),
		(left_column("other_l"), right_column("info", "pool")),
	]);

	assert_eq!(code(order(&on, &pool(&["pool", "pair"]))), "LOOKUP_002");
}

#[test]
fn a_right_key_not_qualified_by_the_alias_is_rejected_with_lookup_002() {
	let on = using(&[(left_column("pool_l"), left_column("pool"))]);

	assert_eq!(code(order(&on, &pool(&["pool"]))), "LOOKUP_002");
}

#[test]
fn a_right_key_qualified_by_another_alias_is_rejected_with_lookup_002() {
	let on = using(&[(left_column("pool_l"), right_column("base", "pool"))]);

	assert_eq!(code(order(&on, &pool(&["pool"]))), "LOOKUP_002");
}

#[test]
fn a_right_object_with_no_partition_is_rejected_with_lookup_002() {
	let on = using(&[(left_column("pool_l"), right_column("info", "pool"))]);

	assert_eq!(code(order(&on, &pool(&[]))), "LOOKUP_002");
}
