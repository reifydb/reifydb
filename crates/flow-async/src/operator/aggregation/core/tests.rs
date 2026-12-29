// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, sync::Arc};

use reifydb_value::value::{Value, datetime::DateTime, value_type::scalar::ScalarType};

use super::{SlotColumn, SlotColumns, SlotRow};

const PPM: u32 = 10_000;

pub(crate) fn slot_column(values: Vec<Value>) -> SlotColumn {
	SlotColumn::Values(values)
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

use reifydb_flow::aggregate::DIGEST_FUNCTION;
use reifydb_value::value::{digest::Digest, duration::Duration};

use super::check_digest_input;

fn digest_of(values: &[f64]) -> Value {
	let mut digest = Digest::new(ScalarType::Float64, PPM).unwrap();
	for v in values {
		digest.add_value(&Value::float64(*v)).unwrap();
	}
	Value::Digest(Box::new(digest))
}

fn code(accuracy: Option<u32>, values: Vec<Value>) -> String {
	check_digest_input(DIGEST_FUNCTION, accuracy, &values).expect_err("the input must be refused").0.code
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
		check_digest_input(DIGEST_FUNCTION, accuracy, &values)
			.unwrap_or_else(|err| panic!("{values:?} with accuracy {accuracy:?} must pass, got {err}"));
	}
}

#[test]
fn digest_slot_values_pass_through_the_slot_column_and_read_back_equal() {
	// A digest slot cell must read back the exact digest put in, or the merged quantiles drift.
	let digest = digest_of(&[1.0, 2.0, 40.0]);
	let digest_type = digest.get_type();
	let values = vec![digest.clone(), Value::none_of(digest_type), digest_of(&[])];

	let columns = Arc::new(SlotColumns(vec![slot_column(values.clone())]));
	let cell = |row: usize| SlotRow::new(columns.clone(), row, DateTime::default()).cell(0).map(Cow::into_owned);

	assert_eq!(cell(0), Some(digest));
	assert!(matches!(cell(1), Some(Value::None { .. })));
	assert_eq!(cell(2), Some(values[2].clone()));
}
