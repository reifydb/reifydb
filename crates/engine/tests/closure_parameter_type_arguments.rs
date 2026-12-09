// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{
	params::Params,
	value::{Value, column_view::ColumnView, system_columns::user_columns, value_type::ValueType},
};

#[test]
fn a_closure_parameter_typed_with_a_parameterised_type_parses_and_binds() {
	// A UDF accepts Option(int32) and utf8(10) parameters, so a closure with them must never fail to parse.
	let t = TestEngine::new();

	for (param_type, arg, expected) in [
		(
			"Option(int32)",
			"none",
			Value::None {
				inner: ValueType::Int32,
			},
		),
		("utf8(10)", "'hi'", Value::Utf8("hi".to_string())),
	] {
		let rql = format!("let $f = ($x: {param_type}) {{ $x }}; map {{ v: $f({arg}) }}");
		let result = t.inner().query_as(TestEngine::identity(), &rql, Params::None);

		if let Some(err) = result.error {
			panic!("{param_type}: the closure must parse and run, got {:?}", err.diagnostic());
		}
		let (field, array) = user_columns(&*Box::leak(Box::new(batch_from_frame(&result.frames[0])))).next().unwrap();
		assert_eq!(
			ColumnView::try_from((array, field.as_ref())).unwrap().get_value(0),
			expected,
			"{param_type}"
		);
	}
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}
