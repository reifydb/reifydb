// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::type_spec::TypeSpec;
use serde_json::{Error, Value as JsonValue, from_str, from_value, to_string};

use crate::{
	json::{from::result_sets_from_json, wire_type::to_json},
	result_set::ResultSet,
};

pub fn result_sets_from_fixture_json(json: &str) -> Result<Vec<ResultSet>, Error> {
	let mut result_sets: JsonValue = from_str(json)?;
	rewrite_types(&mut result_sets)?;
	result_sets_from_json(&to_string(&result_sets)?)
}

fn rewrite_types(result_sets: &mut JsonValue) -> Result<(), Error> {
	let Some(result_sets) = result_sets.as_array_mut() else {
		return Ok(());
	};
	for result_set in result_sets {
		let Some(columns) = result_set.get_mut("columns").and_then(JsonValue::as_array_mut) else {
			continue;
		};
		for column in columns {
			let Some(value) = column.get_mut("type") else {
				continue;
			};
			let parsed: TypeSpec = from_value(value.clone())?;
			*value = to_json(&parsed);
		}
	}
	Ok(())
}
