// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::Arc,
	time::{Duration, Instant},
};

use arrow_array::{Array, ArrayRef, Float64Array};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_core::{
	expression::{Expression, binary::InExpression},
	value::column::{builder::ColumnBuilder, factory, nulls::with_nulls},
};
use reifydb_evaluate::{
	expression::compare::{Equal, compare_columns},
	stack::Variable,
};
use reifydb_value::{
	error::BinaryOp,
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		value_type::{
			ValueType,
			field::{FieldType, to_field},
		},
	},
};

use crate::common::{Env, batch, column, strings, symbols, variable};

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

fn built(name: &str, value_type: ValueType, values: Vec<Value>) -> (FieldRef, ArrayRef) {
	let mut builder = ColumnBuilder::with_capacity(value_type, values.len());
	for value in values {
		match value {
			Value::None {
				..
			} => builder.push_none(),
			value => builder.push_value(value),
		}
	}
	builder.finish(name)
}

fn raw_floats(values: Vec<f64>) -> (FieldRef, ArrayRef) {
	let field = to_field("v", &FieldType::from(ValueType::Float64));
	(Arc::new(field), Arc::new(Float64Array::from(values)))
}

fn decimal(text: &str) -> Value {
	Value::Decimal(text.parse::<Decimal>().unwrap())
}

fn float(value: f64) -> Value {
	Value::Float64(OrderedF64::try_from(value).unwrap())
}

fn naive(input: &(FieldRef, ArrayRef), items: &[Value], negated: bool) -> Vec<String> {
	// One Equal kernel per row and item, the row rebuilt from its value the way the row interpreter reads it.
	let view = ColumnView::try_from(input).unwrap();
	let inner = view.get_type().inner_type().clone();
	(0..input.1.len())
		.map(|index| {
			let row = view.get_value(index);
			if items.is_empty() {
				return negated.to_string();
			}
			if matches!(row, Value::None { .. }) {
				return "none".to_string();
			}
			let built = built("v", inner.clone(), vec![row]);
			let cell = match built.1.data_type() == input.0.data_type() {
				true => (input.0.clone(), built.1),
				false => built,
			};
			let mut found = Some(false);
			for item in items {
				let item = factory::from_one("item", item.clone());
				let answer =
					compare_columns::<Equal>(&cell, &item, Fragment::internal("=="), |_, _, _| {
						panic!("{:?} is not comparable", BinaryOp::Equal)
					})
					.unwrap();
				match ColumnView::try_from(&answer).unwrap().get_value(0) {
					Value::Bool(true) => {
						found = Some(true);
						break;
					}
					Value::Bool(false) => {}
					_ => found = None,
				}
			}
			match found {
				Some(found) => (found != negated).to_string(),
				None => "none".to_string(),
			}
		})
		.collect()
}

fn assert_parity(label: &str, input: (FieldRef, ArrayRef), lists: Vec<Vec<Value>>) {
	for items in lists {
		let env = Env::with_symbols(symbols(vec![("items", Variable::scalar(Value::List(items.clone())))]));
		for negated in [false, true] {
			let answer = env.lowered(&member(negated), batch(vec![input.clone()])).unwrap();
			assert_eq!(
				strings(&answer),
				naive(&input, &items, negated),
				"{label} items {items:?} negated {negated}"
			);
		}
	}
}

#[test]
fn membership_answers_what_one_equal_per_item_answers() {
	// A set lookup that drifts from the per item Equal kernel would keep or drop different rows for x in $list.
	let int_input = masked(factory::int32("v", [1, 5, 0, -3, 0]), vec![true, true, false, true, true]);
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
	let utf8_input = built("v", ValueType::Utf8, vec![text("a"), text("b"), text(""), Value::none(), text("ccc")]);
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

	let float_input = raw_floats(vec![f64::NAN, -0.0, 0.0, 1.5, -2.25]);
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

	let decimal_input = built(
		"v",
		ValueType::decimal(Precision::new(10), Scale::new(2)),
		vec![decimal("1.50"), decimal("-2.25"), decimal("0.00"), Value::none()],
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
	let wide_input = built(
		"v",
		ValueType::Int128,
		vec![Value::Int128(huge), Value::Int128(1), Value::Int128(-huge), Value::Int128(0), Value::none()],
	);
	let tiny = format!("0.{}1", "0".repeat(37));
	let one = format!("1.{}", "0".repeat(38));
	assert_parity("int128 against scale 38", wide_input, vec![vec![decimal(&tiny), decimal(&one)]]);

	let decimal_against_wide = built(
		"v",
		ValueType::decimal(Precision::new(10), Scale::new(2)),
		vec![decimal("1.00"), decimal("-2.25"), Value::none()],
	);
	assert_parity(
		"decimal against int128",
		decimal_against_wide,
		vec![vec![Value::Int128(1), Value::Int128(huge)], vec![Value::Int128(-2), Value::none()]],
	);
}

#[test]
fn a_large_list_costs_one_lookup_per_row() {
	// A per item scan per row turns 20,000 rows against 20,000 items into minutes, as the canvas key filter did.
	let count = 20_000;
	let items = (0..count).map(|i| Value::Int32(i * 2)).collect::<Vec<_>>();
	let env = Env::with_symbols(symbols(vec![("items", Variable::scalar(Value::List(items)))]));
	let input = batch(vec![factory::int32("v", 0..count)]);

	let started = Instant::now();
	let answer = env.lowered(&member(false), input).unwrap();
	let elapsed = started.elapsed();

	let answers = strings(&answer);
	assert_eq!(answers.iter().filter(|answer| *answer == "true").count(), count as usize / 2);
	assert!(elapsed < Duration::from_secs(2), "20,000 rows in a 20,000 item list took {elapsed:?}");
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
