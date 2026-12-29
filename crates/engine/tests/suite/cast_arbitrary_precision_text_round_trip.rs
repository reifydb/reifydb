// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::{
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

fn query(t: &TestEngine, rql: &str) -> Vec<ResultSet> {
	let result = t.inner().query_as(TestEngine::identity(), rql, Params::None);
	if let Some(err) = result.error {
		panic!("{rql}: the query must succeed, got {:?}", err.diagnostic());
	}
	result.result_sets
}

fn column(result_sets: &[ResultSet], name: &str) -> (TypeSpec, Vec<Value>) {
	let (_, value_type, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("no column {name}"));
	(
		TypeSpec {
			value_type: value_type.value_type,
			optional: value_type.optional,
		},
		values,
	)
}

#[test]
fn a_utf8_cast_to_int_uint_or_decimal_gives_that_type_with_the_parsed_value() {
	// Text must parse into the arbitrary-precision type, otherwise the text cast only works in one direction.
	let t = TestEngine::new();

	let (text, target, expected_type, expected_text) =
		("1.5", "decimal", TypeSpec::bare(ValueType::DECIMAL), "1.5000000000");
	let result_sets = query(&t, &format!("map {{ v: cast('{text}', {target}) }}"));

	let (ty, values) = column(&result_sets, "v");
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
		let result_sets = query(&t, &format!("map {{ n: {source}, v: cast({source}, utf8) }}"));

		let (_, numbers) = column(&result_sets, "n");
		assert_eq!(
			column(&result_sets, "v"),
			(TypeSpec::bare(ValueType::Utf8), vec![Value::Utf8(numbers[0].to_string())]),
			"{target} {text}"
		);
	}
}
