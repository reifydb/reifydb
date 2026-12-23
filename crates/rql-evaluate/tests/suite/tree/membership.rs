// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::time::{Duration, Instant};

use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_expression::{Expression, binary::InExpression, compound::PrefixOperator};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		value_type::ValueType,
	},
};

use crate::tree::common::{
	Column, Env, arith, batch, col, column, compare, in_list, masked, none, number, prefix, strings, symbols, text,
	variable,
};

fn member(negated: bool) -> Expression {
	Expression::In(InExpression {
		value: Box::new(column("v")),
		list: Box::new(variable("$items")),
		negated,
		fragment: Fragment::internal(if negated {
			"not in"
		} else {
			"in"
		}),
	})
}

fn decimal(text: &str) -> Value {
	Value::Decimal(text.parse::<Decimal>().unwrap())
}

fn float(value: f64) -> Value {
	Value::Float64(OrderedF64::try_from(value).unwrap())
}

fn one_equal_per_item(input: &Column, items: &[Value], negated: bool) -> Vec<String> {
	// Kleene OR per row and item: a hit must win, else a none item must turn a miss into none.
	let mut found = vec![Some(false); input.2.len()];
	for item in items {
		let env = Env::with_symbols(symbols(vec![("item", Variable::scalar(item.clone()))]));
		let equal = compare("==", column("v"), variable("$item"));
		let answer = env.lowered(&equal, batch(vec![input.clone()])).unwrap();
		for (row, value) in found.iter_mut().zip(answer.2) {
			*row = match (*row, value) {
				(Some(true), _) | (_, Value::Bool(true)) => Some(true),
				(None, _)
				| (
					_,
					Value::None {
						..
					},
				) => None,
				(Some(false), Value::Bool(false)) => Some(false),
				(_, other) => panic!("{item:?} == answered {other:?}"),
			};
		}
	}
	found.into_iter()
		.map(|row| match row {
			Some(found) => (found != negated).to_string(),
			None => "none".to_string(),
		})
		.collect()
}

fn assert_parity(label: &str, input: Column, lists: Vec<Vec<Value>>) {
	for items in lists {
		let env = Env::with_symbols(symbols(vec![(
			"items",
			Variable::scalar(Value::list_literal(items.clone())),
		)]));
		for negated in [false, true] {
			let answer = env.lowered(&member(negated), batch(vec![input.clone()])).unwrap();
			assert_eq!(
				strings(&answer),
				one_equal_per_item(&input, &items, negated),
				"{label} items {items:?} negated {negated}"
			);
		}
	}
}

#[test]
fn membership_answers_what_one_equal_per_item_answers() {
	// A set lookup that drifts from one == per item would keep or drop different rows for x in $list.
	let int_input = masked(
		col(
			"v",
			ValueType::Int32,
			vec![Value::Int32(1), Value::Int32(5), Value::Int32(0), Value::Int32(-3), Value::Int32(0)],
		),
		vec![true, true, false, true, true],
	);
	assert_parity(
		"int",
		int_input,
		vec![
			vec![Value::Int32(1), Value::Int32(-3)],
			vec![Value::Int32(1), Value::none()],
			vec![Value::Int8(5), Value::Int32(-3), Value::none()],
			vec![Value::Int64(5), Value::Int64(7)],
			vec![Value::Int32(42)],
			vec![Value::Int32(1), Value::none_of(ValueType::Int32)],
			vec![Value::none()],
			vec![],
		],
	);

	let text = |s: &str| Value::Utf8(s.to_string());
	let utf8_input = masked(
		col("v", ValueType::Utf8, vec![text("a"), text("b"), text(""), Value::none(), text("ccc")]),
		vec![true, true, true, false, true],
	);
	assert_parity(
		"utf8",
		utf8_input,
		vec![
			vec![text("a"), text("")],
			vec![text("zz"), Value::none()],
			vec![text("ccc"), Value::none_of(ValueType::Utf8)],
			vec![],
		],
	);

	let float_input = col("v", ValueType::Float64, vec![float(-0.0), float(0.0), float(1.5), float(-2.25)]);
	assert_parity(
		"float",
		float_input,
		vec![
			vec![float(0.0), float(1.5)],
			vec![float(-0.0)],
			vec![float(-2.25), Value::none()],
			vec![Value::Int32(0)],
			vec![Value::Float32(OrderedF32::try_from(1.5f32).unwrap())],
			vec![],
		],
	);

	let decimal_input = masked(
		col(
			"v",
			ValueType::decimal(Precision::new(10), Scale::new(2)),
			vec![decimal("1.50"), decimal("-2.25"), decimal("0.00"), Value::none()],
		),
		vec![true, true, true, false],
	);
	assert_parity(
		"decimal",
		decimal_input,
		vec![
			vec![decimal("1.5")],
			vec![decimal("-2.250")],
			vec![decimal("0.0"), decimal("1.5"), Value::none()],
			vec![Value::Int32(0)],
			vec![],
		],
	);

	let huge = 10i128.pow(38);
	let wide_input = masked(
		col(
			"v",
			ValueType::Int128,
			vec![
				Value::Int128(huge),
				Value::Int128(1),
				Value::Int128(-huge),
				Value::Int128(0),
				Value::none(),
			],
		),
		vec![true, true, true, true, false],
	);
	let tiny = format!("0.{}1", "0".repeat(37));
	let one = format!("1.{}", "0".repeat(38));
	assert_parity("int128 against scale 38", wide_input, vec![vec![decimal(&tiny), decimal(&one)]]);

	let decimal_against_wide = masked(
		col(
			"v",
			ValueType::decimal(Precision::new(10), Scale::new(2)),
			vec![decimal("1.00"), decimal("-2.25"), Value::none()],
		),
		vec![true, true, false],
	);
	assert_parity(
		"decimal against int128",
		decimal_against_wide,
		vec![vec![Value::Int128(1), Value::Int128(huge)], vec![Value::Int128(-2), Value::none()]],
	);
}

#[test]
fn a_typed_none_item_of_a_wider_type_answers_like_one_equal_per_item() {
	// A typed none item must not vote on the set target, otherwise x in $list errors where one == per item answers.
	let int_input = masked(
		col(
			"v",
			ValueType::Int32,
			vec![Value::Int32(1), Value::Int32(5), Value::Int32(0), Value::Int32(-3), Value::Int32(0)],
		),
		vec![true, true, false, true, true],
	);
	assert_parity(
		"int typed none",
		int_input,
		vec![
			vec![Value::Int32(1), Value::none_of(ValueType::Int64)],
			vec![Value::none_of(ValueType::Int64), Value::Int32(1)],
			vec![Value::none_of(ValueType::Int64)],
		],
	);
}

#[test]
fn a_large_list_costs_one_lookup_per_row() {
	// A per item scan per row turns 20,000 rows against 20,000 items into minutes, as the canvas key filter did.
	let count = 20_000;
	let items = (0..count).map(|i| Value::Int32(i * 2)).collect::<Vec<_>>();
	let env = Env::with_symbols(symbols(vec![("items", Variable::scalar(Value::list_literal(items)))]));
	let input = batch(vec![col("v", ValueType::Int32, (0..count).map(Value::Int32).collect())]);

	let started = Instant::now();
	let answer = env.lowered(&member(false), input).unwrap();
	let elapsed = started.elapsed();

	let answers = strings(&answer);
	assert_eq!(answers.iter().filter(|answer| *answer == "true").count(), count as usize / 2);
	assert!(elapsed < Duration::from_secs(2), "20,000 rows in a 20,000 item list took {elapsed:?}");
}

fn negative(value: &str) -> Expression {
	prefix(PrefixOperator::Minus(Fragment::internal("-")), number(value))
}

fn assert_written_parity(label: &str, input: Column, lists: Vec<Vec<Expression>>) {
	// A hit must win over a none item, and only a none item may turn a miss into none.
	for items in lists {
		let env = Env::new();
		let mut found = vec![Some(false); input.2.len()];
		for item in &items {
			let equal = compare("==", column("v"), item.clone());
			let answer = strings(&env.lowered(&equal, batch(vec![input.clone()])).unwrap());
			for (row, answer) in found.iter_mut().zip(answer) {
				*row = match (*row, answer.as_str()) {
					(Some(true), _) | (_, "true") => Some(true),
					(None, _) | (_, "none") => None,
					(Some(false), "false") => Some(false),
					(_, other) => panic!("{item:?} == answered {other}"),
				};
			}
		}
		for negated in [false, true] {
			let list = in_list(column("v"), items.clone(), negated);
			let answer = env.lowered(&list, batch(vec![input.clone()])).unwrap();
			let expected = found
				.iter()
				.map(|row| row.map_or("none".to_string(), |found| (found != negated).to_string()))
				.collect::<Vec<_>>();
			assert_eq!(strings(&answer), expected, "{label} items {items:?} negated {negated}");
		}
	}
}

#[test]
fn a_written_list_answers_what_one_equal_per_item_answers() {
	// A set that widens, signs or skips an item differently from == would keep or drop different rows.
	assert_written_parity(
		"int2",
		masked(
			col(
				"v",
				ValueType::Int16,
				vec![Value::Int16(1), Value::Int16(-5), Value::Int16(300), Value::Int16(0)],
			),
			vec![true, true, true, false],
		),
		vec![
			vec![number("1"), number("300")],
			vec![number("1"), number("40000"), number("300")],
			vec![negative("5"), number("2")],
			vec![number("1"), none()],
			vec![none(), number("40000"), number("1")],
			vec![none()],
			vec![number("1.0"), number("300.00"), number("0.5")],
			vec![number("1"), number("1")],
		],
	);
	assert_written_parity(
		"uint8",
		col("v", ValueType::Uint64, vec![Value::Uint64(0), Value::Uint64(7), Value::Uint64(u64::MAX)]),
		vec![
			vec![number("7"), number("18446744073709551615")],
			vec![negative("7"), number("0")],
			vec![number("340282366920938463463374607431768211455"), number("7")],
		],
	);
	assert_written_parity(
		"utf8",
		masked(
			col(
				"v",
				ValueType::Utf8,
				vec![
					Value::Utf8("a".to_string()),
					Value::Utf8("A".to_string()),
					Value::Utf8(String::new()),
					Value::none(),
				],
			),
			vec![true, true, true, false],
		),
		vec![vec![text("a"), text("")], vec![text("a"), none()], vec![text("zz")]],
	);
	assert_written_parity(
		"float8",
		col("v", ValueType::Float64, vec![float(-0.0), float(0.0), float(1.5), float(-2.25)]),
		vec![
			vec![number("0"), number("1.5")],
			vec![negative("0.0")],
			vec![negative("2.25"), number("40000"), none()],
		],
	);
	assert_written_parity(
		"decimal",
		masked(
			col(
				"v",
				ValueType::decimal(Precision::new(10), Scale::new(2)),
				vec![
					decimal("1.50"),
					decimal("-2.25"),
					decimal("22.25"),
					decimal("0.00"),
					Value::none(),
				],
			),
			vec![true, true, true, true, false],
		),
		vec![
			vec![number("1.5"), number("22.25")],
			vec![number("1.500"), negative("2.25"), number("0")],
			vec![number("22.2500001"), none()],
		],
	);
}

#[test]
fn a_match_before_a_failing_item_gives_no_error() {
	// A computed item must be reached only after every earlier item missed, otherwise a matching row fails the
	// query.
	let list = in_list(column("v"), vec![number("1"), arith("/", number("1"), number("0"))], false);
	let env = Env::new();

	let hit = env.lowered(&list, batch(vec![col("v", ValueType::Int32, vec![Value::Int32(1)])])).unwrap();
	assert_eq!(strings(&hit), vec!["true"]);

	let miss = env.lowered(&list, batch(vec![col("v", ValueType::Int32, vec![Value::Int32(2)])]));
	assert!(miss.is_err(), "a row that misses the first item must reach the division by zero, got {miss:?}");
}
