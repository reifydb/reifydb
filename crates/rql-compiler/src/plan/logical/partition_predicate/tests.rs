// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		column::{Column, ColumnIndex},
		id::column::ColumnId,
	},
	partition::partition_of_exact_values,
};
use reifydb_rql_expression::{
	binary::{AndExpression, EqExpression, GreaterThanExpression, InExpression, OrExpression},
	compound::{ListExpression, ListItems},
	constant::{CastExpression, TypeExpression},
	identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::TypeConstraint,
		dictionary::DictionaryId,
		temporal::parse::{date::parse_date, datetime::parse_datetime},
		uuid::parse::parse_uuid4,
		value_type::type_spec::TypeSpec,
	},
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

fn bool(value: &str) -> Expression {
	Expression::Constant(ConstantExpression::Bool {
		fragment: Fragment::internal(value),
	})
}

fn cast(inner: Expression, ty: ValueType) -> Expression {
	Expression::Cast(CastExpression {
		fragment: Fragment::internal("cast"),
		expression: Box::new(inner),
		to: TypeExpression {
			fragment: Fragment::internal("ty"),
			ty,
			optional: false,
			constraint: None,
		},
	})
}

fn eq(left: Expression, right: Expression) -> Expression {
	Expression::Equal(EqExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("=="),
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

fn by(names: &[&str]) -> Vec<PartitionColumn> {
	names.iter().map(|n| PartitionColumn::stored(*n)).collect()
}

#[test]
fn prunes_utf8() {
	let columns = vec![col("region", ValueType::Utf8)];
	let condition = eq(column_ref("region"), text("east"));
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["region"])),
		Some(partition_of_exact_values(&[Value::Utf8("east".to_string())]).unwrap())
	);
}

#[test]
fn prunes_utf8_with_reversed_operands() {
	let columns = vec![col("region", ValueType::Utf8)];
	let condition = eq(text("east"), column_ref("region"));
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["region"])),
		Some(partition_of_exact_values(&[Value::Utf8("east".to_string())]).unwrap())
	);
}

#[test]
fn prunes_int32_as_declared_type_not_smallest_fitting() {
	let columns = vec![col("tenant", ValueType::Int32)];
	let condition = eq(column_ref("tenant"), number("1"));
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["tenant"])),
		Some(partition_of_exact_values(&[Value::Int32(1)]).unwrap())
	);
	assert_ne!(
		extract_partition(&condition, &columns, &by(&["tenant"])),
		Some(partition_of_exact_values(&[Value::Int8(1)]).unwrap()),
		"an Int8 hash would point at a partition the writer never wrote"
	);
}

#[test]
fn prunes_int64() {
	let columns = vec![col("tenant", ValueType::Int64)];
	let condition = eq(column_ref("tenant"), number("9000000000"));
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["tenant"])),
		Some(partition_of_exact_values(&[Value::Int64(9_000_000_000)]).unwrap())
	);
}

#[test]
fn prunes_optional_int32_as_its_bare_type() {
	// none rows never equal 5, so pruning an optional column to the partition of Int32(5) must not lose a match.
	let mut tenant = col("tenant", ValueType::Int32);
	tenant.constraint = TypeConstraint::optional_of(ValueType::Int32);
	let columns = vec![tenant];
	let condition = eq(column_ref("tenant"), number("5"));
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["tenant"])),
		Some(partition_of_exact_values(&[Value::Int32(5)]).unwrap())
	);
}

#[test]
fn prunes_uint64() {
	let columns = vec![col("tenant", ValueType::Uint64)];
	let condition = eq(column_ref("tenant"), number("7"));
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["tenant"])),
		Some(partition_of_exact_values(&[Value::Uint64(7)]).unwrap())
	);
}

#[test]
fn prunes_boolean() {
	let columns = vec![col("active", ValueType::Bool)];
	let condition = eq(column_ref("active"), bool("true"));
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["active"])),
		Some(partition_of_exact_values(&[Value::Bool(true)]).unwrap())
	);
}

#[test]
fn prunes_date_via_cast() {
	let columns = vec![col("d", ValueType::Date)];
	let condition = eq(column_ref("d"), cast(text("2024-06-20"), ValueType::Date));
	let expected = Value::Date(parse_date(Fragment::internal("2024-06-20")).unwrap());
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["d"])),
		Some(partition_of_exact_values(&[expected]).unwrap())
	);
}

#[test]
fn prunes_datetime_via_cast() {
	let columns = vec![col("ts", ValueType::DateTime)];
	let literal = "2024-06-20T10:00:00Z";
	let condition = eq(column_ref("ts"), cast(text(literal), ValueType::DateTime));
	let expected = Value::DateTime(parse_datetime(Fragment::internal(literal)).unwrap());
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["ts"])),
		Some(partition_of_exact_values(&[expected]).unwrap())
	);
}

#[test]
fn prunes_uuid4_via_cast() {
	let columns = vec![col("u", ValueType::Uuid4)];
	let literal = "6ba7b810-9dad-41d1-80b4-00c04fd430c8";
	let condition = eq(column_ref("u"), cast(text(literal), ValueType::Uuid4));
	let expected = Value::Uuid4(parse_uuid4(Fragment::internal(literal)).unwrap());
	assert_eq!(
		extract_partition(&condition, &columns, &by(&["u"])),
		Some(partition_of_exact_values(&[expected]).unwrap())
	);
}

#[test]
fn prunes_multi_column_in_partition_by_order() {
	let columns = vec![col("region", ValueType::Utf8), col("tenant", ValueType::Int32)];
	let expected = partition_of_exact_values(&[Value::Utf8("east".to_string()), Value::Int32(1)]).unwrap();

	let forward = and(eq(column_ref("region"), text("east")), eq(column_ref("tenant"), number("1")));
	assert_eq!(extract_partition(&forward, &columns, &by(&["region", "tenant"])), Some(expected.clone()));

	let reversed = and(eq(column_ref("tenant"), number("1")), eq(column_ref("region"), text("east")));
	assert_eq!(extract_partition(&reversed, &columns, &by(&["region", "tenant"])), Some(expected));
}

#[test]
fn multi_column_partition_is_order_sensitive() {
	let columns = vec![col("region", ValueType::Utf8), col("tier", ValueType::Utf8)];
	let condition = and(eq(column_ref("region"), text("east")), eq(column_ref("tier"), text("gold")));
	let a = extract_partition(&condition, &columns, &by(&["region", "tier"]));
	let b = extract_partition(&condition, &columns, &by(&["tier", "region"]));
	assert_ne!(a, b, "partition_by order must feed the hash");
}

#[test]
fn declines_partial_predicate_on_multi_column_partition() {
	let columns = vec![col("region", ValueType::Utf8), col("tier", ValueType::Utf8)];
	let condition = eq(column_ref("region"), text("east"));
	assert_eq!(extract_partition(&condition, &columns, &by(&["region", "tier"])), None);
}

#[test]
fn declines_float64() {
	let columns = vec![col("f", ValueType::Float64)];
	let condition = eq(column_ref("f"), number("0.0"));
	assert_eq!(extract_partition(&condition, &columns, &by(&["f"])), None);
}

#[test]
fn declines_decimal() {
	let columns = vec![col("d", ValueType::DECIMAL)];
	let condition = eq(column_ref("d"), number("1.0"));
	assert_eq!(extract_partition(&condition, &columns, &by(&["d"])), None);
}

#[test]
fn declines_blob() {
	let columns = vec![col("b", ValueType::Blob)];
	let condition = eq(column_ref("b"), text("576f726c64"));
	assert_eq!(extract_partition(&condition, &columns, &by(&["b"])), None);
}

#[test]
fn declines_dictionary_encoded_column() {
	let mut column = col("region", ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)));
	column.dictionary_id = Some(DictionaryId(1));
	let condition = eq(column_ref("region"), text("east"));
	assert_eq!(extract_partition(&condition, &[column], &by(&["region"])), None);
}

#[test]
fn declines_cast_to_mismatched_type() {
	let columns = vec![col("tenant", ValueType::Int32)];
	let condition = eq(column_ref("tenant"), cast(text("1"), ValueType::Int64));
	assert_eq!(extract_partition(&condition, &columns, &by(&["tenant"])), None);
}

#[test]
fn declines_out_of_range_numeric_literal() {
	let columns = vec![col("tenant", ValueType::Int8)];
	let condition = eq(column_ref("tenant"), number("300"));
	assert_eq!(extract_partition(&condition, &columns, &by(&["tenant"])), None);
}

#[test]
fn declines_kind_mismatched_literal() {
	let columns = vec![col("region", ValueType::Utf8)];
	let condition = eq(column_ref("region"), number("5"));
	assert_eq!(extract_partition(&condition, &columns, &by(&["region"])), None);
}

#[test]
fn declines_undefined_literal() {
	let columns = vec![col("region", ValueType::Utf8)];
	let condition = eq(
		column_ref("region"),
		Expression::Constant(ConstantExpression::None {
			fragment: Fragment::internal("none"),
		}),
	);
	assert_eq!(extract_partition(&condition, &columns, &by(&["region"])), None);
}

#[test]
fn declines_disjunction() {
	let columns = vec![col("region", ValueType::Utf8)];
	let condition = or(eq(column_ref("region"), text("east")), eq(column_ref("region"), text("west")));
	assert_eq!(extract_partition(&condition, &columns, &by(&["region"])), None);
}

#[test]
fn declines_non_equality_predicate() {
	let columns = vec![col("tenant", ValueType::Int32)];
	let condition = Expression::GreaterThan(GreaterThanExpression {
		left: Box::new(column_ref("tenant")),
		right: Box::new(number("1")),
		fragment: Fragment::internal(">"),
	});
	assert_eq!(extract_partition(&condition, &columns, &by(&["tenant"])), None);
}

#[test]
fn declines_unknown_partition_column() {
	let columns = vec![col("region", ValueType::Utf8)];
	let condition = eq(column_ref("region"), text("east"));
	assert_eq!(extract_partition(&condition, &columns, &by(&["nope"])), None);
}

#[test]
fn declines_empty_partition_by() {
	let columns = vec![col("region", ValueType::Utf8)];
	let condition = eq(column_ref("region"), text("east"));
	assert_eq!(extract_partition(&condition, &columns, &[]), None);
}

fn dictionary_col(name: &str) -> Column {
	let mut column = col(name, ValueType::Utf8);
	column.dictionary_id = Some(DictionaryId(7));
	column
}

fn variable(name: &str) -> Expression {
	Expression::Variable(VariableExpression {
		fragment: Fragment::internal(name),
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

fn through_seven(key: PartitionKey) -> PartitionKey {
	PartitionKey::Dictionary {
		dictionary: DictionaryId(7),
		key: Box::new(key),
	}
}

#[test]
fn a_dictionary_constant_takes_the_run_time_key_path() {
	let columns = vec![dictionary_col("pool")];
	let condition = eq(column_ref("pool"), text("pool-a"));

	assert_eq!(extract_partition(&condition, &columns, &by(&["pool"])), None);
	assert_eq!(
		extract_partition_keys(&condition, &columns, &by(&["pool"])),
		Some(vec![through_seven(PartitionKey::Constant(Value::Utf8("pool-a".to_string())))])
	);
}

#[test]
fn a_dictionary_variable_is_wrapped_with_its_dictionary() {
	let columns = vec![dictionary_col("pool")];
	let condition = eq(column_ref("pool"), variable("$key"));

	assert_eq!(
		extract_partition_keys(&condition, &columns, &by(&["pool"])),
		Some(vec![through_seven(PartitionKey::Variable {
			variable: VariableExpression {
				fragment: Fragment::internal("$key"),
			},
			ty: ValueType::Utf8,
		})])
	);
}

#[test]
fn a_dictionary_in_list_is_wrapped_as_one_key() {
	let columns = vec![dictionary_col("pool")];
	let condition = in_list(column_ref("pool"), vec![text("a"), text("b")]);

	assert_eq!(
		extract_partition_keys(&condition, &columns, &by(&["pool"])),
		Some(vec![through_seven(PartitionKey::In(vec![
			PartitionKey::Constant(Value::Utf8("a".to_string())),
			PartitionKey::Constant(Value::Utf8("b".to_string())),
		]))])
	);
}

#[test]
fn a_plain_constant_still_encodes_at_plan_time_only() {
	let columns = vec![col("region", ValueType::Utf8)];
	let condition = eq(column_ref("region"), text("east"));

	assert_eq!(extract_partition_keys(&condition, &columns, &by(&["region"])), None);
}

fn by_value(name: &str) -> Vec<PartitionColumn> {
	vec![PartitionColumn::value(name)]
}

#[test]
fn a_value_keyed_dictionary_constant_encodes_at_plan_time_without_a_lookup() {
	// a marked column must be addressed by the string itself, otherwise the read needs the dictionary to prune.
	let columns = vec![dictionary_col("pool")];
	let condition = eq(column_ref("pool"), text("pool-a"));

	assert_eq!(
		extract_partition(&condition, &columns, &by_value("pool")),
		Some(partition_of_exact_values(&[Value::Utf8("pool-a".to_string())]).unwrap())
	);
	assert_eq!(extract_partition_keys(&condition, &columns, &by_value("pool")), None);
}

#[test]
fn a_value_keyed_dictionary_variable_is_never_wrapped_with_its_dictionary() {
	// a wrapped key is looked up to an id, and an id never addresses a partition keyed by the string.
	let columns = vec![dictionary_col("pool")];
	let condition = eq(column_ref("pool"), variable("$key"));

	assert_eq!(
		extract_partition_keys(&condition, &columns, &by_value("pool")),
		Some(vec![PartitionKey::Variable {
			variable: VariableExpression {
				fragment: Fragment::internal("$key"),
			},
			ty: ValueType::Utf8,
		}])
	);
}

#[test]
fn a_value_keyed_dictionary_in_list_is_never_wrapped_with_its_dictionary() {
	// an in list must encode each string directly, otherwise a string missing from the dictionary is an id miss.
	let columns = vec![dictionary_col("pool")];
	let condition =
		and(in_list(column_ref("pool"), vec![text("a"), variable("$b")]), eq(column_ref("x"), number("1")));

	assert_eq!(
		extract_partition_keys(&condition, &columns, &by_value("pool")),
		Some(vec![PartitionKey::In(vec![
			PartitionKey::Constant(Value::Utf8("a".to_string())),
			PartitionKey::Variable {
				variable: VariableExpression {
					fragment: Fragment::internal("$b"),
				},
				ty: ValueType::Utf8,
			},
		])])
	);
}

#[test]
fn a_value_keyed_column_declared_as_a_dictionary_id_parses_constants_as_the_decoded_type() {
	// the constant must be read as the decoded type, otherwise a column typed as an id never prunes.
	let mut column = col("pool", ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)));
	column.dictionary_id = Some(DictionaryId(7));
	let condition = eq(column_ref("pool"), text("pool-a"));

	assert_eq!(
		extract_partition(&condition, &[column], &by_value("pool")),
		Some(partition_of_exact_values(&[Value::Utf8("pool-a".to_string())]).unwrap())
	);
}

#[test]
fn a_value_keyed_column_next_to_an_id_keyed_column_keeps_the_lookup_for_the_id_only() {
	// the mode is per column, otherwise one marker switches the lookup off for its unmarked neighbour.
	let columns = vec![dictionary_col("pool"), dictionary_col("pair")];
	let partition_by = vec![PartitionColumn::value("pool"), PartitionColumn::stored("pair")];
	let condition = and(eq(column_ref("pool"), text("p")), eq(column_ref("pair"), text("q")));

	assert_eq!(extract_partition(&condition, &columns, &partition_by), None);
	assert_eq!(
		extract_partition_keys(&condition, &columns, &partition_by),
		Some(vec![
			PartitionKey::Constant(Value::Utf8("p".to_string())),
			through_seven(PartitionKey::Constant(Value::Utf8("q".to_string()))),
		])
	);
}

#[test]
fn a_value_keyed_column_and_a_plain_column_prune_as_one_static_partition() {
	// the static key must hold both parts in declared order, otherwise it addresses another partition.
	let columns = vec![dictionary_col("pool"), col("tenant", ValueType::Int32)];
	let partition_by = vec![PartitionColumn::value("pool"), PartitionColumn::stored("tenant")];
	let condition = and(eq(column_ref("tenant"), number("3")), eq(column_ref("pool"), text("p")));

	assert_eq!(
		extract_partition(&condition, &columns, &partition_by),
		Some(partition_of_exact_values(&[Value::Utf8("p".to_string()), Value::Int32(3)]).unwrap())
	);
}

#[test]
fn a_range_on_a_value_keyed_column_does_not_prune() {
	// only equality and in may prune here, otherwise a range is planned before range pruning exists.
	let columns = vec![dictionary_col("pool")];
	let condition = Expression::GreaterThan(GreaterThanExpression {
		left: Box::new(column_ref("pool")),
		right: Box::new(text("a")),
		fragment: Fragment::internal(">"),
	});

	assert_eq!(extract_partition(&condition, &columns, &by_value("pool")), None);
	assert_eq!(extract_partition_keys(&condition, &columns, &by_value("pool")), None);
}

#[test]
fn an_unmarked_column_declared_as_a_dictionary_id_still_reads_constants_as_the_id_type() {
	// the marker alone may change how a constant is read, otherwise unmarked columns start to prune differently.
	let mut column = col("pool", ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)));
	column.dictionary_id = Some(DictionaryId(7));
	let condition = eq(column_ref("pool"), text("pool-a"));

	let columns = [column];

	assert_eq!(extract_partition(&condition, &columns, &by(&["pool"])), None);
	assert_eq!(extract_partition_keys(&condition, &columns, &by(&["pool"])), None);
}
