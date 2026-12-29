// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod http;
mod ws;

use std::{collections::HashMap, sync::Arc};

use reifydb_client::{Params, ResultSet, Value, ValueType};
use reifydb_testing_core::rows::typed_columns;
use reifydb_value::value::value_type::type_spec::TypeSpec;

pub fn option(inner: ValueType) -> TypeSpec {
	TypeSpec::optional(inner)
}

pub fn ordinal(value: Value) -> Params {
	Params::Ordinal(Arc::new(vec![value]))
}

pub fn named(value: Value) -> Params {
	Params::Named(Arc::new(HashMap::from([("v".to_string(), value)])))
}

pub fn named_as(name: &str, value: Value) -> Params {
	Params::Named(Arc::new(HashMap::from([(name.to_string(), value)])))
}

pub fn list_of_records(rows: Vec<Vec<(&str, Value)>>) -> Value {
	Value::list_literal(
		rows.into_iter()
			.map(|fields| {
				Value::record_literal(
					fields.into_iter().map(|(name, value)| (name.to_string(), value)).collect(),
				)
			})
			.collect(),
	)
}

/// The echoed column must come back with the parameter's type, not just a value that
/// prints the same, so the type is asserted separately from the single row.
pub fn assert_echoed(result_sets: &[ResultSet], expected_type: TypeSpec, expected: Value) {
	assert_eq!(result_sets.len(), 1, "expected one result set, got {}", result_sets.len());
	let (name, field_type, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.next()
		.expect("the first column reads");
	assert_eq!(name, "v");
	assert_eq!(values.len(), 1);
	assert_eq!(
		TypeSpec {
			value_type: field_type.value_type,
			optional: field_type.optional
		},
		expected_type
	);
	assert_eq!(values[0], expected);
}
