// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	column::{Column, ColumnIndex},
	id::column::ColumnId,
};
use reifydb_rql_expression::{
	binary::{
		AndExpression, BetweenExpression, EqExpression, GreaterThanEqExpression, GreaterThanExpression,
		InExpression, LessThanEqExpression, LessThanExpression, OrExpression,
	},
	compound::{ListExpression, ListItems},
	constant::ConstantExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{ColumnExpression, ParameterExpression, VariableExpression},
};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, constraint::TypeConstraint, dictionary::DictionaryId},
};

use super::*;

fn col(name: &str, ty: ValueType) -> Column {
	Column {
		id: ColumnId(1),
		name: name.to_string(),
		constraint: TypeConstraint::of(ty),
		properties: Vec::new(),
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id: None,
	}
}

fn dictionary_col(name: &str) -> Column {
	let mut column = col(name, ValueType::Utf8);
	column.dictionary_id = Some(DictionaryId(7));
	column
}

fn column_ref(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("t")),
		name: Fragment::internal(name),
	}))
}

fn text(value: &str) -> Expression {
	Expression::Constant(ConstantExpression::Text {
		fragment: Fragment::internal(value),
	})
}

fn number(value: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(value),
	})
}

fn parameter(name: &str) -> Expression {
	Expression::Parameter(ParameterExpression::Ordinal {
		fragment: Fragment::internal(name),
	})
}

fn eq(left: Expression, right: Expression) -> Expression {
	Expression::Equal(EqExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("=="),
	})
}

fn gt(left: Expression, right: Expression) -> Expression {
	Expression::GreaterThan(GreaterThanExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal(">"),
	})
}

fn ge(left: Expression, right: Expression) -> Expression {
	Expression::GreaterThanEqual(GreaterThanEqExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal(">="),
	})
}

fn lt(left: Expression, right: Expression) -> Expression {
	Expression::LessThan(LessThanExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("<"),
	})
}

fn le(left: Expression, right: Expression) -> Expression {
	Expression::LessThanEqual(LessThanEqExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("<="),
	})
}

fn between(value: Expression, lower: Expression, upper: Expression) -> Expression {
	Expression::Between(BetweenExpression {
		value: Box::new(value),
		lower: Box::new(lower),
		upper: Box::new(upper),
		fragment: Fragment::internal("between"),
	})
}

fn and(left: Expression, right: Expression) -> Expression {
	Expression::And(AndExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("and"),
	})
}

fn or(left: Expression, right: Expression) -> Expression {
	Expression::Or(OrExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("or"),
	})
}

fn in_list(value: Expression, items: Vec<Expression>) -> Expression {
	Expression::In(InExpression {
		value: Box::new(value),
		list: Box::new(Expression::List(ListExpression {
			expressions: ListItems::Items(items),
			fragment: Fragment::internal("list"),
		})),
		negated: false,
		fragment: Fragment::internal("in"),
	})
}

fn stored(names: &[&str]) -> Vec<PartitionColumn> {
	names.iter().map(|name| PartitionColumn::stored(*name)).collect()
}

fn int(value: i32) -> Box<PartitionKey> {
	Box::new(PartitionKey::Constant(Value::Int32(value)))
}

fn range(start: Bound<Box<PartitionKey>>, end: Bound<Box<PartitionKey>>) -> PartitionKey {
	PartitionKey::Range {
		start,
		end,
	}
}

fn day() -> Vec<Column> {
	vec![col("day", ValueType::Int32)]
}

fn pool_day_hour() -> Vec<Column> {
	vec![col("pool", ValueType::Utf8), col("day", ValueType::Int32), col("hour", ValueType::Int32)]
}

fn keys(condition: &Expression, columns: &[Column], by: &[PartitionColumn]) -> Option<Vec<PartitionKey>> {
	scan_partition_keys(condition, columns, by).expect("the filter plans")
}

#[test]
fn every_comparison_keeps_its_value_bound_and_edge() {
	// The plan must carry value bounds with their exact edge, otherwise the flip at run time picks the wrong side.
	let cases = [
		(gt(column_ref("day"), number("3")), range(Bound::Excluded(int(3)), Bound::Unbounded)),
		(ge(column_ref("day"), number("3")), range(Bound::Included(int(3)), Bound::Unbounded)),
		(lt(column_ref("day"), number("3")), range(Bound::Unbounded, Bound::Excluded(int(3)))),
		(le(column_ref("day"), number("3")), range(Bound::Unbounded, Bound::Included(int(3)))),
		(gt(number("3"), column_ref("day")), range(Bound::Unbounded, Bound::Excluded(int(3)))),
		(le(number("3"), column_ref("day")), range(Bound::Included(int(3)), Bound::Unbounded)),
		(
			between(column_ref("day"), number("3"), number("9")),
			range(Bound::Included(int(3)), Bound::Included(int(9))),
		),
		(
			and(ge(column_ref("day"), number("3")), lt(column_ref("day"), number("9"))),
			range(Bound::Included(int(3)), Bound::Excluded(int(9))),
		),
	];
	for (condition, expected) in cases {
		assert_eq!(
			keys(&condition, &day(), &stored(&["day"])),
			Some(vec![PartitionKey::Prefix(vec![expected])])
		);
	}
}

#[test]
fn the_first_bound_of_a_side_is_kept_and_the_filter_does_the_rest() {
	// Only one bound per side may reach the plan, otherwise two lower bounds would need a comparison at plan time.
	let condition = and(gt(column_ref("day"), number("3")), gt(column_ref("day"), number("7")));
	assert_eq!(
		keys(&condition, &day(), &stored(&["day"])),
		Some(vec![PartitionKey::Prefix(vec![range(Bound::Excluded(int(3)), Bound::Unbounded)])])
	);
}

#[test]
fn a_range_follows_an_equality_prefix_and_never_skips_a_column() {
	// A range may only sit on the column after the prefix, otherwise the byte range spans foreign partitions.
	let by = stored(&["pool", "day", "hour"]);
	let pool = PartitionKey::Constant(Value::utf8("p"));

	let after = and(eq(column_ref("pool"), text("p")), gt(column_ref("day"), number("3")));
	assert_eq!(
		keys(&after, &pool_day_hour(), &by),
		Some(vec![PartitionKey::Prefix(vec![pool.clone(), range(Bound::Excluded(int(3)), Bound::Unbounded)])])
	);

	let skipped = and(eq(column_ref("pool"), text("p")), gt(column_ref("hour"), number("3")));
	assert_eq!(keys(&skipped, &pool_day_hour(), &by), Some(vec![PartitionKey::Prefix(vec![pool])]));

	let unled = gt(column_ref("day"), number("3"));
	assert_eq!(keys(&unled, &pool_day_hour(), &by), None);
}

#[test]
fn a_leading_equality_or_in_prunes_by_prefix_and_a_full_equality_stays_exact() {
	// Fewer equalities than columns must become a prefix, while a full equality must keep its exact partition path.
	let by = stored(&["pool", "day"]);
	let columns = &pool_day_hour()[..2];

	let leading = eq(column_ref("pool"), text("p"));
	assert_eq!(
		keys(&leading, columns, &by),
		Some(vec![PartitionKey::Prefix(vec![PartitionKey::Constant(Value::utf8("p"))])])
	);

	let listed = in_list(column_ref("pool"), vec![text("p"), text("q")]);
	assert_eq!(
		keys(&listed, columns, &by),
		Some(vec![PartitionKey::Prefix(vec![PartitionKey::In(vec![
			PartitionKey::Constant(Value::utf8("p")),
			PartitionKey::Constant(Value::utf8("q")),
		])])])
	);

	let full = and(eq(column_ref("pool"), text("p")), eq(column_ref("day"), number("3")));
	assert_eq!(extract_partition_prefix(&full, columns, &by), None);
}

#[test]
fn a_parameter_bound_is_planned_as_a_variable_of_the_column_type() {
	// A parameter must reach run time typed as the column, otherwise its bound encodes as another type.
	let condition = ge(column_ref("day"), parameter("$1"));
	let expected = range(
		Bound::Included(Box::new(PartitionKey::Variable {
			variable: VariableExpression {
				fragment: Fragment::internal("$1"),
			},
			ty: ValueType::Int32,
		})),
		Bound::Unbounded,
	);
	assert_eq!(keys(&condition, &day(), &stored(&["day"])), Some(vec![PartitionKey::Prefix(vec![expected])]));
}

#[test]
fn a_disjunction_or_an_unreadable_bound_never_prunes() {
	// A bound that is not a clean conjunct of the column type must decline, otherwise rows outside it are lost.
	let by = stored(&["day"]);
	for condition in [
		or(gt(column_ref("day"), number("3")), eq(column_ref("day"), number("1"))),
		gt(column_ref("day"), text("3")),
		gt(column_ref("day"), number("3.5")),
		gt(column_ref("day"), number("5000000000")),
		gt(column_ref("day"), column_ref("day")),
	] {
		assert_eq!(keys(&condition, &day(), &by), None, "{condition:?}");
	}
}

#[test]
fn a_range_on_a_dictionary_id_column_is_refused_at_plan_time() {
	// Ids follow insertion order, so a range on an id-keyed column must fail loudly rather than prune wrongly.
	let columns = vec![dictionary_col("mint"), col("day", ValueType::Int32)];
	let by = stored(&["mint", "day"]);
	for condition in [
		ge(column_ref("mint"), text("A")),
		lt(text("A"), column_ref("mint")),
		between(column_ref("mint"), text("A"), text("B")),
		and(eq(column_ref("day"), number("1")), le(column_ref("mint"), text("B"))),
	] {
		let error =
			scan_partition_keys(&condition, &columns, &by).expect_err("a range on an id must be refused");
		let diagnostic = error.diagnostic();
		assert_eq!(diagnostic.code, "PART_011", "{condition:?}");
		assert_eq!(
			diagnostic.message,
			"cannot filter partition column `mint` by a range: it is keyed by dictionary::id(mint), whose order is not the order of the values"
		);
	}
}

#[test]
fn a_range_behind_an_equality_on_a_dictionary_id_column_still_prunes() {
	// The id column may lead by equality through its lookup, otherwise a plain range behind it can never prune.
	let columns = vec![dictionary_col("mint"), col("day", ValueType::Int32)];
	let condition = and(eq(column_ref("mint"), text("sol")), gt(column_ref("day"), number("3")));
	let lookup = PartitionKey::Dictionary {
		dictionary: DictionaryId(7),
		key: Box::new(PartitionKey::Constant(Value::utf8("sol"))),
	};
	assert_eq!(
		keys(&condition, &columns, &stored(&["mint", "day"])),
		Some(vec![PartitionKey::Prefix(vec![lookup, range(Bound::Excluded(int(3)), Bound::Unbounded)])])
	);
}

#[test]
fn a_range_on_a_dictionary_value_column_prunes_on_the_decoded_text() {
	// A value-keyed column holds the text in its key, so a range must plan on the text and never through a lookup.
	let columns = vec![dictionary_col("mint")];
	let condition = ge(column_ref("mint"), text("A"));
	assert_eq!(
		keys(&condition, &columns, &[PartitionColumn::value("mint")]),
		Some(vec![PartitionKey::Prefix(vec![range(
			Bound::Included(Box::new(PartitionKey::Constant(Value::utf8("A")))),
			Bound::Unbounded,
		)])])
	);
}
