// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::{
	params::Params,
	value::{Value, value_type::ValueType},
};

#[test]
fn appending_an_untyped_none_row_to_an_int32_variable_stores_a_none_of_int32() {
	// The unified column is optional Int32, so a plain none kept as written differs from none_of(Int32).
	let t = TestEngine::new();
	let rql = "append $x from [{ v: cast(1, int32) }]; append $x from [{ v: none }]; from $x";
	let result = t.inner().command_as(TestEngine::identity(), rql, Params::None);
	if let Some(e) = result.error {
		panic!("command failed: {e:?}");
	}
	let result_set = result.result_sets.last().unwrap();
	let column = result_set.layout.position("v").expect("column v");
	let values: Vec<Value> =
		result_set.rows.iter().map(|row| result_set.layout.values(row)[column].clone()).collect();
	assert_eq!(values, vec![Value::Int32(1), Value::none_of(ValueType::Int32)]);
}
