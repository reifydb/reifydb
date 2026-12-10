// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::typed_columns;
use reifydb_value::{
	params::Params,
	value::{Value, value_type::ValueType},
};

#[test]
fn a_decimal_cast_to_utf8_gives_its_text() {
	// Every fixed-width number casts to text, so an arbitrary-precision number must never be the exception.
	let t = TestEngine::new();

	let (source, expected) = ("cast('1.5', decimal)", "1.5000000000");
	let result =
		t.inner().query_as(TestEngine::identity(), &format!("map {{ v: cast({source}, utf8) }}"), Params::None);

	if let Some(err) = result.error {
		panic!("{source}: the cast to utf8 must succeed, got {:?}", err.diagnostic());
	}
	let (_, value_type, values) =
		typed_columns(&result.frames[0].layout, &result.frames[0].rows).into_iter().next().unwrap();
	assert_eq!(
		(value_type.value_type, value_type.optional, values[0].clone()),
		(ValueType::Utf8, false, Value::Utf8(expected.to_string())),
		"{source}"
	);
}
