// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_core::value::column::{factory, nulls::with_nulls};

use crate::common::{Env, Recorded, and, batch, between, column, compare, field_access, number};

#[test]
fn a_field_on_a_non_variable_object_keeps_the_old_error() {
	// A field on any other object must still run the object first and raise the old error.
	let mut recorded = Recorded::inline(&[
		"RUNTIME_009 \"\" Field 'f' not found on variable '<expression>' []",
		"QUERY_001 \"missing\" column not found []",
	]);
	let env = Env::new();
	let input = batch(vec![factory::int32("a", [1, 2])]);

	for (object, code) in [("a", "RUNTIME_009"), ("missing", "QUERY_001")] {
		let expression = field_access(column(object), "f");
		let lowered = env.lowered(&expression, input.clone()).unwrap_err();
		let old = recorded.old(&env, &expression, input.clone()).unwrap_err();
		assert_eq!(lowered, old, "error of {object}.f");
		assert_eq!(lowered.code, code, "code of {object}.f");
	}
}

#[test]
fn a_field_on_a_non_variable_object_lowers_with_the_rest_of_its_expression() {
	// The field error must surface at run time after the between over a nullable column answers.
	let env = Env::new();
	let input = batch(vec![masked(factory::int32("a", [5, 0, 20]), vec![true, false, true])]);
	let expression = and(
		between(column("a"), number("2"), number("10")),
		compare("==", field_access(number("1"), "y"), number("1")),
	);

	let lowered = env.lowered(&expression, input).unwrap_err();

	assert_eq!(lowered.code, "RUNTIME_009");
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
