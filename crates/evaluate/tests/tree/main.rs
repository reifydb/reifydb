// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[allow(dead_code)]
#[path = "../lower/common.rs"]
mod common;
mod differential;
mod membership;

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use common::{
	Env, alias, and, arith, batch, between, cast, column, compare, conditional, in_list, list, none, not, number,
	or, strings, symbols, text, tuple, variable,
};
use reifydb_codec::row::view::Row;
use reifydb_core::{
	expression::{Expression, binary::InExpression},
	interface::{
		catalog::property::{ColumnPropertyKind, ColumnSaturationStrategy},
		evaluate::TargetColumn,
	},
	value::column::{
		arith::{
			ArithOp, arith_target,
			context::{ArithContext, Overflow},
			mul::mul_columns,
		},
		factory,
		nulls::with_nulls,
	},
};
use reifydb_evaluate::{
	stack::Variable,
	tree::{Layout, ResolvedExpr, Tree},
};
use reifydb_rql::expression::parse_expression;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		dictionary::{DictionaryEntryId, DictionaryId},
		enum_variant::EnumVariant,
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};

fn numbers() -> RecordBatch {
	batch(vec![
		masked(factory::int32("a", [0, 5, 0, -3]), vec![true, true, false, true]),
		factory::int32("b", [2, 0, 7, -3]),
		factory::utf8("s", ["x".to_string(), "12".to_string(), "".to_string(), "y".to_string()]),
	])
}

fn row_of(tree: &Tree, input: &RecordBatch, index: usize) -> Row {
	let cells = tree.reads().iter().map(|read| {
		ColumnView::try_from((input.column(*read), input.schema_ref().field(*read))).unwrap().get_value(index)
	});
	Row::new(Default::default(), cells.collect())
}

fn inner_of(field: &FieldRef) -> ValueType {
	from_field(field).unwrap().value_type.unwrap().inner_type().clone()
}

fn dictionary_column(name: &str, dictionary: u64, entries: Vec<u32>) -> (FieldRef, ArrayRef) {
	let (_, array) = factory::dictionary_id(name, entries.into_iter().map(DictionaryEntryId::U4));
	let field = to_field(
		name,
		&FieldType {
			value_type: Some(ValueType::DictionaryId),
			dictionary_id: Some(DictionaryId(dictionary)),
			..FieldType::default()
		},
	);
	(Arc::new(field), array)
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
		let ctx = env.ctx(input.clone());
		let tree = Tree::resolve(&expression, &Layout::of(input.schema()), &ctx).unwrap();
		let view = ColumnView::try_from(&whole).unwrap();

		assert_eq!(tree.field(), &whole.0, "{expression:?}");
		for index in 0..input.num_rows() {
			let alone = tree.eval(&row_of(&tree, &input, index), ctx.statement).unwrap();
			assert_eq!(alone, view.get_value(index), "{expression:?} row {index}");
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
		let ctx = env.ctx(input.clone());
		let tree = Tree::resolve(&expression, &Layout::of(input.schema()), &ctx).unwrap();
		let expected = inner_of(tree.field());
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
	let input = batch(vec![factory::int32("a", [0, 5])]);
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
	let input = batch(vec![factory::int32("a", [0, 5]), factory::int32("one", [1, 1])]);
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
		Variable::scalar(Value::List(vec![Value::Int32(1), Value::none()])),
	)]));
	let input = batch(vec![masked(factory::int32("a", [1, 5, 0]), vec![true, true, false])]);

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
	let left =
		factory::decimal("l", Precision::new(10), Scale::new(2), decimals(&["1.50", "-2.25", "12345678.99"]));
	let right = factory::decimal("r", Precision::new(5), Scale::new(3), decimals(&["1.500", "0.001", "2.000"]));
	let target = arith_target(ArithOp::Mul, inner_of(&left.0), inner_of(&right.0));
	let arith_ctx = ArithContext {
		target: None,
		overflow: Overflow::Target,
	};
	let kernel = mul_columns(&arith_ctx, &left, &right, || Fragment::internal("*")).unwrap();

	let answer = env.lowered(&arith("*", column("l"), column("r")), batch(vec![left, right])).unwrap();

	assert_eq!(inner_of(&answer.0), target);
	assert_eq!(answer.1.as_ref(), kernel.1.as_ref());
	let view = ColumnView::try_from(&answer).unwrap();
	for index in 0..3 {
		let Value::Decimal(value) = view.get_value(index) else {
			panic!("row {index} is not a decimal");
		};
		assert_eq!(Some(Scale::new(value.scale())), target.scale(), "row {index}");
	}
}

#[test]
fn take_one_evaluates_the_first_row_only() {
	// With take the later rows must stay unread, otherwise a join probe fails on a row it never asked for.
	let env = Env::new();
	let input = batch(vec![factory::int32("a", [1, 0, 0])]);
	let expression = arith("/", number("10"), column("a"));
	let mut ctx = env.ctx(input.clone());
	ctx.take = Some(1);

	let taken = ResolvedExpr::new(expression.clone(), "test").evaluate(&ctx).unwrap();

	assert_eq!(strings(&taken), vec!["10"]);
	assert_eq!(env.lowered(&expression, input).unwrap_err().code, "NUMBER_007");
}

#[test]
fn enums_dictionaries_and_negative_zero_compare_by_their_bound_target() {
	// Each compare must use the target bound for its types, otherwise equal rows read as different.
	let env = Env::new();
	let status = factory::from_many("status", Value::Enum(EnumVariant::new("status", "Active")), 2);
	let enums = batch(vec![status]);
	let same = batch(vec![dictionary_column("l", 7, vec![1, 2]), dictionary_column("r", 7, vec![1, 3])]);
	let other = batch(vec![dictionary_column("l", 7, vec![1, 2]), dictionary_column("r", 8, vec![1, 3])]);
	let floats = batch(vec![factory::float64("f", [-0.0, 0.0])]);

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
fn the_first_error_follows_row_order_across_expressions() {
	// Rows run outermost, so the error of an earlier row wins over an earlier expression's error in a later row.
	let env = Env::new();
	let input = batch(vec![factory::int32("a", [1, 0]), factory::utf8("s", ["x".to_string(), "2".to_string()])]);
	let late = ResolvedExpr::new(arith("/", number("10"), column("a")), "test");
	let early = ResolvedExpr::new(cast(column("s"), ValueType::Int32), "test");
	let ctx = env.ctx(input);

	let together = ResolvedExpr::evaluate_each(&ctx, &[&late, &early]).unwrap_err();

	assert_eq!(late.evaluate(&ctx).unwrap_err().code, "NUMBER_007");
	assert!(together.code.starts_with("CAST_"), "{}", together.code);
}

#[test]
fn a_tree_keeps_the_variable_read_at_bind_and_a_failed_bind_is_tried_again() {
	// The value must stay the one captured at bind, and a failed bind must not stick once the column appears.
	let mut env = Env::with_symbols(symbols(vec![("x", Variable::scalar(Value::Int32(1)))]));
	let captured = ResolvedExpr::new(variable("$x"), "test");
	let missing = ResolvedExpr::new(column("late"), "test");

	assert_eq!(strings(&captured.evaluate(&env.ctx(common::rows(2))).unwrap()), vec!["1", "1"]);
	env.symbols.set("x".to_string(), Variable::scalar(Value::Int32(2)), false).unwrap();
	assert_eq!(strings(&captured.evaluate(&env.ctx(common::rows(2))).unwrap()), vec!["1", "1"]);

	assert_eq!(missing.evaluate(&env.ctx(common::rows(1))).unwrap_err().code, "QUERY_001");
	assert_eq!(missing.evaluate(&env.ctx(common::rows(1))).unwrap_err().code, "QUERY_001");
	assert!(missing.output_field(&env.ctx(common::rows(1))).is_none());
	let present = batch(vec![factory::int32("late", [4])]);
	assert_eq!(strings(&missing.evaluate(&env.ctx(present)).unwrap()), vec!["4"]);
}

#[test]
fn a_cast_under_saturation_none_is_declared_optional_before_any_row() {
	// The binder must declare the none an out of range value becomes, otherwise a plain typed column holds it.
	let env = Env::new();
	let expression = cast(column("a"), ValueType::Int8);
	let target = TargetColumn::Partial {
		source_name: None,
		column_name: None,
		column_type: ValueType::Int8,
		properties: vec![ColumnPropertyKind::Saturation(ColumnSaturationStrategy::None)],
	};
	let resolved = ResolvedExpr::new(expression.clone(), "test");
	let mut in_range = env.ctx(batch(vec![factory::int32("a", [1, 2])]));
	in_range.target = Some(target.clone());
	let mut out_of_range = env.ctx(batch(vec![factory::int32("a", [1, 300])]));
	out_of_range.target = Some(target);
	let plain = env.lowered(&expression, batch(vec![factory::int32("a", [1, 2])])).unwrap();

	let declared = resolved.output_field(&in_range).unwrap();
	let fits = resolved.evaluate(&in_range).unwrap();
	let drops = resolved.evaluate(&out_of_range).unwrap();

	assert!(declared.is_nullable());
	assert_eq!(fits.0, declared);
	assert_eq!(drops.0, declared);
	assert_eq!(strings(&fits), vec!["1", "2"]);
	assert_eq!(strings(&drops), vec!["1", "none"]);
	assert!(!plain.0.is_nullable());
}

#[test]
fn two_like_expressions_at_different_spans_each_report_their_own_span() {
	// Sharing one bound tree between like expressions would report the other expression's error position.
	let env = Env::new();
	let ctx = env.ctx(batch(vec![factory::int32("a", [0])]));
	let near = ResolvedExpr::new(parse_expression("10 / a").unwrap().remove(0), "test");
	let far = ResolvedExpr::new(parse_expression("        10 / a").unwrap().remove(0), "test");

	let near_error = near.evaluate(&ctx).unwrap_err();
	let far_error = far.evaluate(&ctx).unwrap_err();
	let together = ResolvedExpr::evaluate_each(&ctx, &[&far, &near]).unwrap_err();

	assert_eq!(near_error.code, "NUMBER_007");
	assert_eq!(far_error.code, "NUMBER_007");
	assert_eq!(far_error.fragment.column().0, near_error.fragment.column().0 + 8);
	assert_eq!(together.fragment, far_error.fragment);
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
