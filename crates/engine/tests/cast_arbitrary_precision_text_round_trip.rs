// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{
	params::Params,
	value::{Value, value_type::ValueType},
};

fn query(t: &TestEngine, rql: &str) -> Vec<Frame> {
	let result = t.inner().query_as(TestEngine::identity(), rql, Params::None);
	if let Some(err) = result.error {
		panic!("{rql}: the query must succeed, got {:?}", err.diagnostic());
	}
	result.frames
}

fn column(frames: &[Frame], name: &str) -> (ValueType, Vec<Value>) {
	let column = frame_column(&frames[0], name).unwrap().unwrap_or_else(|| panic!("no column {name}"));
	(column.get_type(), (0..column.len()).map(|i| column.get_value(i)).collect())
}

#[test]
fn a_utf8_cast_to_int_uint_or_decimal_gives_that_type_with_the_parsed_value() {
	// Text must parse into the arbitrary-precision type, otherwise the text cast only works in one direction.
	let t = TestEngine::new();

	let (text, target, expected_type, expected_text) = ("1.5", "decimal", ValueType::DECIMAL, "1.5000000000");
	let frames = query(&t, &format!("map {{ v: cast('{text}', {target}) }}"));

	let (ty, values) = column(&frames, "v");
	assert_eq!(
		(ty, values.iter().map(|v| v.to_string()).collect::<Vec<_>>()),
		(expected_type, vec![expected_text.to_string()]),
		"{target}"
	);
}

#[test]
fn an_arbitrary_precision_number_cast_to_utf8_reads_exactly_as_the_number_displays() {
	// Output renders these values with their display form, so a cast must never produce a different spelling.
	let t = TestEngine::new();

	for (text, target) in [("1.50", "decimal"), ("-0.000000000000000000001", "decimal")] {
		let source = format!("cast('{text}', {target})");
		let frames = query(&t, &format!("map {{ n: {source}, v: cast({source}, utf8) }}"));

		let (_, numbers) = column(&frames, "n");
		assert_eq!(
			column(&frames, "v"),
			(ValueType::Utf8, vec![Value::Utf8(numbers[0].to_string())]),
			"{target} {text}"
		);
	}
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
