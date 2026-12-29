// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

mod differential;
mod membership;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::interface::{
	catalog::property::{ColumnPropertyKind, ColumnSaturationStrategy},
	evaluate::TargetColumn,
};
use reifydb_rql_evaluate::{
	stack::Variable,
	tree::{Layout, Tree, row::overlay_row},
};
use reifydb_rql_expression::{
	Expression,
	binary::{DivExpression, InExpression},
	constant::ConstantExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::ColumnExpression,
};
use reifydb_value::{
	fragment::{Fragment, StatementColumn, StatementLine},
	params::Params,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::{
			Decimal,
			arith::{ArithOp, arith_target},
		},
		dictionary::{DictionaryEntryId, DictionaryId},
		enum_variant::EnumVariant,
		ordered_f64::OrderedF64,
		system_columns::SystemColumn,
		value_type::{
			ValueType, field::FieldType, interned::Interned, scalar::ScalarType, type_spec::TypeSpec,
		},
	},
};

use crate::lower::common::{
	self, Column, Env, Input, alias, and, arith, batch, between, bind, cast, col, column, compare, conditional,
	evaluate, in_list, list, masked, none, not, number, or, run, strings, symbols, text, tuple, variable,
};

fn numbers() -> Input {
	batch(vec![
		masked(
			col(
				"a",
				ValueType::Int32,
				vec![Value::Int32(0), Value::Int32(5), Value::Int32(0), Value::Int32(-3)],
			),
			vec![true, true, false, true],
		),
		col("b", ValueType::Int32, vec![Value::Int32(2), Value::Int32(0), Value::Int32(7), Value::Int32(-3)]),
		col(
			"s",
			ValueType::Utf8,
			vec![
				Value::Utf8("x".to_string()),
				Value::Utf8("12".to_string()),
				Value::Utf8("".to_string()),
				Value::Utf8("y".to_string()),
			],
		),
	])
}

fn row_of(tree: &Tree, input: &Input, index: usize) -> Row {
	let row = &input.rows[index];
	overlay_row(tree.reads().iter().map(|read| row.value(input.layout.columns()[*read].slot)))
}

fn inner_of(field: &FieldType) -> ValueType {
	field.value_type.clone()
}

fn decimal_column(name: &str, precision: Precision, scale: Scale, values: Vec<Decimal>) -> Column {
	col(name, ValueType::decimal(precision, scale), values.into_iter().map(Value::Decimal).collect())
}

fn dictionary_column(name: &str, dictionary: u64, entries: Vec<u32>) -> Column {
	let field = FieldType {
		value_type: ValueType::DictionaryId(ScalarType::Utf8),
		optional: false,
		bytes_max: None,
		dictionary_id: Some(DictionaryId(dictionary)),
		sumtype: None,
		none_only: false,
	};
	let values = entries
		.into_iter()
		.map(|entry| Value::dictionary_id(DictionaryEntryId::U32(entry), ScalarType::Utf8))
		.collect();
	(name.to_string(), field, values)
}

#[test]
fn each_row_alone_answers_what_the_batch_answers() {
	// One row through the tree must equal that row of the batch answer, otherwise the adapter feeds a wrong cell.
	let env = Env::new();
	let input = numbers();
	let expressions = [
		column("a"),
		number("7"),
		arith("+", column("a"), column("b")),
		arith("*", column("b"), number("3")),
		compare("<", column("a"), column("b")),
		compare("==", column("s"), text("x")),
		and(compare(">", column("a"), number("0")), compare(">", column("b"), number("0"))),
		or(compare(">", column("a"), number("0")), compare(">", column("b"), number("0"))),
		not(compare(">", column("a"), number("0"))),
		cast(column("a"), ValueType::Int64),
		conditional(compare(">", column("b"), number("0")), column("a"), vec![], Some(column("b"))),
		conditional(compare(">", column("b"), number("0")), column("a"), vec![], None),
		in_list(column("a"), vec![number("5"), number("-3")], false),
		between(column("b"), number("0"), number("5")),
		tuple(vec![column("a"), column("s")]),
		list(vec![column("a"), column("b")]),
		alias("renamed", arith("-", column("b"), column("a"))),
	];

	for expression in expressions {
		let whole = env.lowered(&expression, input.clone()).unwrap();
		let ctx = env.ctx();
		let tree = Tree::resolve(&expression, &Layout::of(&input.layout), &ctx).unwrap();

		assert_eq!(
			(tree.name(), tree.field_type().unwrap()),
			(whole.0.as_str(), whole.1.clone()),
			"{expression:?}"
		);
		for index in 0..input.rows.len() {
			let alone = tree.eval(&row_of(&tree, &input, index), ctx.statement).unwrap();
			assert_eq!(alone, whole.2[index], "{expression:?} row {index}");
		}
	}
}

#[test]
fn every_none_carries_the_type_of_its_node() {
	// A none typed any instead of its node type must fail, otherwise ==, contains and key bytes read it wrong.
	let env = Env::new();
	let input = numbers();
	let expressions = [
		column("a"),
		arith("+", column("a"), column("b")),
		compare("<", column("a"), column("b")),
		and(compare(">", column("a"), number("0")), compare(">", column("b"), number("0"))),
		not(compare(">", column("a"), number("0"))),
		cast(column("a"), ValueType::Int64),
		conditional(compare(">", column("b"), number("50")), column("s"), vec![], None),
		conditional(compare(">", column("b"), number("5")), none(), vec![], Some(column("a"))),
		in_list(column("a"), vec![number("5"), none()], false),
		between(column("a"), number("0"), number("5")),
	];

	for expression in expressions {
		let ctx = env.ctx();
		let tree = Tree::resolve(&expression, &Layout::of(&input.layout), &ctx).unwrap();
		let expected = inner_of(&tree.field_type().unwrap());
		assert_ne!(expected, ValueType::Any, "{expression:?}");

		let answer = tree.eval(&row_of(&tree, &input, 2), ctx.statement).unwrap();

		assert_eq!(
			answer,
			Value::None {
				inner: expected.clone()
			}
		);
		let Value::None {
			inner,
		} = answer
		else {
			panic!("{expression:?} did not answer a none");
		};
		assert_eq!(inner, expected, "{expression:?}");
	}
}

#[test]
fn and_or_skip_the_right_side_on_a_row_the_left_side_decides() {
	// The right side must not run where the left decides, otherwise its division by zero fails the query.
	let env = Env::new();
	let input = batch(vec![col("a", ValueType::Int32, vec![Value::Int32(0), Value::Int32(5)])]);
	let risky = compare(">", arith("/", number("10"), column("a")), number("1"));

	let guarded_and = and(compare("!=", column("a"), number("0")), risky.clone());
	let guarded_or = or(compare("==", column("a"), number("0")), risky.clone());
	let unguarded = and(risky, compare("!=", column("a"), number("0")));

	assert_eq!(strings(&env.lowered(&guarded_and, input.clone()).unwrap()), vec!["false", "true"]);
	assert_eq!(strings(&env.lowered(&guarded_or, input.clone()).unwrap()), vec!["true", "true"]);
	assert_eq!(env.lowered(&unguarded, input).unwrap_err().code, "NUMBER_007");
}

#[test]
fn only_the_taken_branch_of_an_if_runs() {
	// An untaken branch must not run, otherwise the row it was guarded against fails the query.
	let env = Env::new();
	let input = batch(vec![
		col("a", ValueType::Int32, vec![Value::Int32(0), Value::Int32(5)]),
		col("one", ValueType::Int32, vec![Value::Int32(1), Value::Int32(1)]),
	]);
	let guarded = conditional(
		compare("==", column("a"), number("0")),
		arith("/", number("10"), column("one")),
		vec![],
		Some(arith("/", number("10"), column("a"))),
	);
	let unguarded = conditional(
		compare("==", column("a"), number("5")),
		arith("/", number("10"), column("one")),
		vec![],
		Some(arith("/", number("10"), column("a"))),
	);

	assert_eq!(strings(&env.lowered(&guarded, input.clone()).unwrap()), vec!["10", "2"]);
	assert_eq!(env.lowered(&unguarded, input).unwrap_err().code, "NUMBER_007");
}

#[test]
fn in_with_a_none_item_and_no_match_answers_none() {
	// A none item must turn a miss into none for IN and NOT IN, otherwise a filter keeps or drops unknown rows.
	let env = Env::with_symbols(symbols(vec![(
		"items",
		Variable::scalar(Value::list_literal(vec![Value::Int32(1), Value::none()])),
	)]));
	let input = batch(vec![masked(
		col("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(5), Value::Int32(0)]),
		vec![true, true, false],
	)]);

	let literal = in_list(column("a"), vec![number("1"), none()], false);
	let negated = in_list(column("a"), vec![number("1"), none()], true);
	let from_variable = Expression::In(InExpression {
		value: Box::new(column("a")),
		list: Box::new(variable("$items")),
		negated: false,
		fragment: Fragment::internal("in"),
	});
	let from_variable_negated = Expression::In(InExpression {
		value: Box::new(column("a")),
		list: Box::new(variable("$items")),
		negated: true,
		fragment: Fragment::internal("not in"),
	});

	assert_eq!(strings(&env.lowered(&literal, input.clone()).unwrap()), vec!["true", "none", "none"]);
	assert_eq!(strings(&env.lowered(&negated, input.clone()).unwrap()), vec!["false", "none", "none"]);
	assert_eq!(strings(&env.lowered(&from_variable, input.clone()).unwrap()), vec!["true", "none", "none"]);
	assert_eq!(strings(&env.lowered(&from_variable_negated, input).unwrap()), vec!["false", "none", "none"]);
}

#[test]
fn decimal_arithmetic_takes_scale_and_precision_from_its_node() {
	// The result must carry the node's digits, never the operand value's, otherwise a wider value leaks its scale.
	let env = Env::new();
	let decimals =
		|values: &[&str]| values.iter().map(|value| value.parse::<Decimal>().unwrap()).collect::<Vec<_>>();
	let left = decimal_column("l", Precision::new(10), Scale::new(2), decimals(&["1.50", "-2.25", "12345678.99"]));
	let right = decimal_column("r", Precision::new(5), Scale::new(3), decimals(&["1.500", "0.001", "2.000"]));
	let target = arith_target(ArithOp::Mul, inner_of(&left.1), inner_of(&right.1));
	let answer = env.lowered(&arith("*", column("l"), column("r")), batch(vec![left, right])).unwrap();

	assert_eq!(inner_of(&answer.1), target);
	for index in 0..3 {
		let Value::Decimal(value) = answer.2[index].clone() else {
			panic!("row {index} is not a decimal");
		};
		assert_eq!(Some(Scale::new(value.scale())), target.scale(), "row {index}");
	}
}

#[test]
fn enums_dictionaries_and_negative_zero_compare_by_their_bound_target() {
	// Each compare must use the target bound for its types, otherwise equal rows read as different.
	let env = Env::new();
	let active = Value::Enum(EnumVariant::new(Interned::of("status".to_string()), "Active"));
	let status = col("status", active.get_type(), vec![active; 2]);
	let enums = batch(vec![status]);
	let same = batch(vec![dictionary_column("l", 7, vec![1, 2]), dictionary_column("r", 7, vec![1, 3])]);
	let other = batch(vec![dictionary_column("l", 7, vec![1, 2]), dictionary_column("r", 8, vec![1, 3])]);
	let floats = batch(vec![col(
		"f",
		ValueType::Float64,
		vec![
			Value::Float64(OrderedF64::try_from(-0.0f64).unwrap()),
			Value::Float64(OrderedF64::try_from(0.0f64).unwrap()),
		],
	)]);

	let enum_equal = env.lowered(&compare("==", column("status"), text("active")), enums.clone()).unwrap();
	let enum_ordered = env.lowered(&compare("<", column("status"), text("active")), enums).unwrap_err();
	let dictionary_equal = env.lowered(&compare("==", column("l"), column("r")), same.clone()).unwrap();
	let dictionary_ordered = env.lowered(&compare("<", column("l"), column("r")), same).unwrap_err();
	let dictionary_other = env.lowered(&compare("==", column("l"), column("r")), other).unwrap_err();
	let zero_equal = env.lowered(&compare("==", column("f"), number("0.0")), floats.clone()).unwrap();
	let zero_less = env.lowered(&compare("<", column("f"), number("0.0")), floats).unwrap();

	assert_eq!(strings(&enum_equal), vec!["true", "true"]);
	assert_eq!(enum_ordered.code, "OPERATOR_024");
	assert_eq!(strings(&dictionary_equal), vec!["true", "false"]);
	assert_eq!(dictionary_ordered.code, "OPERATOR_024");
	assert_eq!(dictionary_other.code, "OPERATOR_022");
	assert_eq!(strings(&zero_equal), vec!["true", "true"]);
	assert_eq!(strings(&zero_less), vec!["false", "false"]);
}

#[test]
fn a_tree_keeps_the_variable_read_at_bind_and_a_failed_bind_is_tried_again() {
	// The value must stay the one captured at bind, and a failed bind must not stick once the column appears.
	let mut env = Env::with_symbols(symbols(vec![("x", Variable::scalar(Value::Int32(1)))]));
	let two = common::rows(2);
	let one = common::rows(1);
	let captured = bind(&variable("$x"), &env.ctx(), &two).unwrap();
	let missing = column("late");

	assert_eq!(strings(&run(&captured, &env.ctx(), &two).unwrap()), vec!["1", "1"]);
	env.symbols.set("x".to_string(), Variable::scalar(Value::Int32(2)), false).unwrap();
	assert_eq!(strings(&run(&captured, &env.ctx(), &two).unwrap()), vec!["1", "1"]);

	assert_eq!(evaluate(&env.ctx(), &one, &missing).unwrap_err().code, "QUERY_001");
	assert_eq!(evaluate(&env.ctx(), &one, &missing).unwrap_err().code, "QUERY_001");
	assert!(bind(&missing, &env.ctx(), &one).is_err());
	let present = batch(vec![col("late", ValueType::Int32, vec![Value::Int32(4)])]);
	assert_eq!(strings(&evaluate(&env.ctx(), &present, &missing).unwrap()), vec!["4"]);
}

#[test]
fn a_cast_under_saturation_none_is_declared_optional_before_any_row() {
	// The binder must declare the none an out of range value becomes, otherwise a plain typed column holds it.
	let env = Env::new();
	let expression = cast(column("a"), ValueType::Int8);
	let target = TargetColumn::Partial {
		source_name: None,
		column_name: None,
		column_type: TypeSpec::bare(ValueType::Int8),
		properties: vec![ColumnPropertyKind::Saturation(ColumnSaturationStrategy::None)],
	};
	let small = batch(vec![col("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)])]);
	let large = batch(vec![col("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(300)])]);
	let mut in_range = env.ctx();
	in_range.target = Some(target.clone());
	let mut out_of_range = env.ctx();
	out_of_range.target = Some(target);
	let plain = env.lowered(&expression, small.clone()).unwrap();

	let declared = bind(&expression, &in_range, &small).unwrap();
	let declared = (declared.name().to_string(), declared.field_type().unwrap());
	let fits = evaluate(&in_range, &small, &expression).unwrap();
	let drops = evaluate(&out_of_range, &large, &expression).unwrap();

	assert!(declared.1.optional);
	assert_eq!((fits.0.clone(), fits.1.clone()), declared);
	assert_eq!((drops.0.clone(), drops.1.clone()), declared);
	assert_eq!(strings(&fits), vec!["1", "2"]);
	assert_eq!(strings(&drops), vec!["1", "none"]);
	assert!(!plain.1.optional);
}

fn ten_divided_by_a(text: &str) -> Expression {
	let source: Arc<str> = Arc::from(text);
	let start = u32::try_from(text.len() - "10 / a".len()).unwrap();
	let at = |from: u32, to: u32| Fragment::Statement {
		source: Arc::clone(&source),
		range: start + from..start + to,
		line: StatementLine(1),
		column: StatementColumn(start + from + 1),
	};
	Expression::Div(DivExpression {
		left: Box::new(Expression::Constant(ConstantExpression::Number {
			fragment: at(0, 2),
		})),
		right: Box::new(Expression::Column(ColumnExpression(ColumnIdentifier {
			object: ColumnObject::Qualified {
				namespace: Fragment::internal("_context"),
				name: Fragment::internal("_context"),
			},
			name: at(5, 6),
		}))),
		fragment: at(3, 4),
	})
}

#[test]
fn two_like_expressions_at_different_spans_each_report_their_own_span() {
	// Sharing one bound tree between like expressions would report the other expression's error position.
	let env = Env::new();
	let input = batch(vec![col("a", ValueType::Int32, vec![Value::Int32(0)])]);
	let ctx = env.ctx();
	let near = ten_divided_by_a("10 / a");
	let far = ten_divided_by_a("        10 / a");

	let near_error = evaluate(&ctx, &input, &near).unwrap_err();
	let far_error = evaluate(&ctx, &input, &far).unwrap_err();

	assert_eq!(near_error.code, "NUMBER_007");
	assert_eq!(far_error.code, "NUMBER_007");
	assert_eq!(far_error.fragment.column().0, near_error.fragment.column().0 + 8);
}

#[test]
fn a_bare_name_resolves_to_the_user_column_and_a_hashed_one_to_the_system_column() {
	// Each name must find only its own column, otherwise rownum reads the row number instead of user data.
	let layout = RowLayout::overlay([
		("rownum".to_string(), FieldType::from(ValueType::Int32)),
		("x".to_string(), FieldType::from(ValueType::Int32)),
		(SystemColumn::RowNumbers.name().to_string(), FieldType::from(SystemColumn::RowNumbers.ty())),
	])
	.unwrap();
	let layout = Layout::of(&layout);
	assert_eq!(layout.resolve("rownum"), Some(0));
	assert_eq!(layout.resolve("#rownum"), Some(2));
	assert_eq!(layout.resolve("x"), Some(1));
	assert_eq!(layout.resolve("created_at"), None);
	assert_eq!(layout.resolve("missing"), None);
}

#[test]
fn a_plain_none_parameter_outside_the_symbol_table_is_untyped() {
	// A plain none must be untyped on every read path, or it fails to take the other side's type here alone.
	let env = Env::with_params(Params::from(HashMap::from([("p".to_string(), Value::none())])));
	let (_, field, values) = evaluate(
		&env.ctx(),
		&common::rows(1),
		&arith("+", variable("$p"), cast(number("1"), ValueType::Int32)),
	)
	.unwrap();
	assert_eq!(field.value_type, ValueType::Int32);
	assert!(field.optional);
	assert_eq!(values, vec![Value::none_of(ValueType::Int32)]);
}
