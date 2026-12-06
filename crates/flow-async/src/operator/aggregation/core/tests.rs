// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::value::column::builder::ColumnBuilder;
use reifydb_value::value::{Value, datetime::DateTime, value_type::ValueType};

use super::{SlotColumn, SlotColumns, SlotRow};

const PPM: u32 = 10_000;

pub(crate) fn slot_column(values: Vec<Value>) -> SlotColumn {
	let value_type = values
		.iter()
		.find_map(|value| match value {
			Value::None {
				..
			} => None,
			other => Some(other.get_type()),
		})
		.or_else(|| {
			values.iter().find_map(|value| match value {
				Value::None {
					inner,
				} => Some(inner.clone()),
				_ => None,
			})
		})
		.unwrap_or(ValueType::Any);
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(value_type)), values.len());
	for value in values {
		builder.push_value(value);
	}
	let (field, array) = builder.finish("slot");
	SlotColumn::Array(field, array)
}

pub(crate) fn slot_row(values: Vec<Option<Value>>) -> SlotRow {
	let columns = values
		.into_iter()
		.map(|value| match value {
			Some(value) => slot_column(vec![value]),
			None => SlotColumn::Absent,
		})
		.collect();
	SlotRow::new(Arc::new(SlotColumns(columns)), 0, DateTime::default())
}

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_flow::aggregate::DIGEST_FUNCTION;
use reifydb_value::value::{column_view::ColumnView, digest::Digest, duration::Duration};

use super::{check_digest_input, typed_column};

fn column(values: Vec<Value>) -> (FieldRef, ArrayRef) {
	let first_type = values.iter().find(|value| !matches!(value, Value::None { .. })).map(Value::get_type);
	let mut builder = ColumnBuilder::with_capacity(first_type.unwrap_or(ValueType::Float64), values.len());
	for value in values {
		builder.push_value(value);
	}
	builder.finish("v")
}

fn digest_of(values: &[f64]) -> Value {
	let mut digest = Digest::new(ValueType::Float64, PPM).unwrap();
	for v in values {
		digest.add_value(&Value::float64(*v)).unwrap();
	}
	Value::Digest(Box::new(digest))
}

fn code(accuracy: Option<u32>, values: Vec<Value>) -> String {
	check_digest_input(DIGEST_FUNCTION, accuracy, &ColumnView::try_from(&column(values)).unwrap())
		.expect_err("the input must be refused")
		.0
		.code
}

#[test]
fn raw_values_without_an_accuracy_are_refused_before_they_reach_the_slot() {
	assert_eq!(code(None, vec![Value::none(), Value::float64(1.5)]), "FLOW_055");
}

#[test]
fn a_digest_input_with_an_accuracy_is_refused_before_it_reaches_the_slot() {
	assert_eq!(code(Some(PPM), vec![digest_of(&[1.0, 2.0])]), "FLOW_056");
}

#[test]
fn a_value_the_digest_cannot_hold_is_refused_even_after_valid_rows() {
	let values = vec![
		Value::Duration(Duration::from_days(2).unwrap()),
		Value::Duration(Duration::from_months(1).unwrap()),
	];
	assert_eq!(code(Some(PPM), values), "FLOW_057");
}

#[test]
fn accepted_inputs_and_all_none_columns_pass_the_check() {
	for (accuracy, values) in [
		(Some(PPM), vec![Value::float64(1.5), Value::none(), Value::float64(-3.0)]),
		(None, vec![digest_of(&[1.0]), Value::none(), digest_of(&[4.0, 9.0])]),
		(None, vec![Value::none(), Value::none()]),
		(Some(PPM), vec![Value::none()]),
	] {
		let data = column(values.clone());
		check_digest_input(DIGEST_FUNCTION, accuracy, &ColumnView::try_from(&data).unwrap())
			.unwrap_or_else(|err| panic!("{values:?} with accuracy {accuracy:?} must pass, got {err}"));
	}
}

#[test]
fn digest_slot_values_pass_through_the_slot_column_and_read_back_equal() {
	let digest = digest_of(&[1.0, 2.0, 40.0]);
	let digest_type = digest.get_type();
	let values = [digest.clone(), Value::none_of(digest_type.clone()), digest_of(&[])];

	let (field, array) = typed_column("d", None, values.iter()).unwrap();
	let view = ColumnView::try_from((&array, field.as_ref())).unwrap();

	assert_eq!(view.get_type().inner_type(), &digest_type);
	assert_eq!(view.get_value(0), digest);
	assert!(matches!(view.get_value(1), Value::None { .. }));
	assert_eq!(view.get_value(2), values[2]);
}
