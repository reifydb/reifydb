// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	json::wire_type::to_json,
	result_set::{ResultSet, column_type, encode::encode_result_sets, options::EncodeOptions},
	row::layout::LayoutColumn,
};
use reifydb_value::{
	reifydb_assertions,
	value::{Value, change_op::ChangeOp, system_columns::SystemColumn, value_type::ValueType},
};
use serde_json::{self, Map, Value as JsonValue, to_string as json_to_string};

pub const CONTENT_TYPE_JSON: &str = "application/vnd.reifydb.json";
pub const CONTENT_TYPE_RESULT_SETS: &str = "application/vnd.reifydb.results";
pub const CONTENT_TYPE_RBCF: &str = "application/vnd.reifydb.rbcf";

pub fn encode_result_sets_rbcf(result_sets: &[ResultSet]) -> Result<Vec<u8>, String> {
	encode_result_sets(result_sets, &EncodeOptions::fast()).map_err(|e| e.to_string())
}

pub struct ResolvedResponse {
	pub content_type: String,
	pub body: String,
}

pub fn resolve_change_json(result_sets: Vec<ResultSet>) -> Result<ResolvedResponse, String> {
	let envelopes: Vec<JsonValue> = result_sets.iter().map(change_envelope).collect::<Result<_, String>>()?;
	Ok(json_response(json_to_string(&envelopes).map_err(|e| e.to_string())?))
}

fn change_envelope(result_set: &ResultSet) -> Result<JsonValue, String> {
	let rows = result_set_json_rows(result_set)?;

	let mut envelope = Map::new();
	if let Some(op) = result_set.op {
		envelope.insert("op".to_string(), JsonValue::from(ChangeOp::as_u8(op)));
	}
	envelope.insert("types".to_string(), result_set_types(result_set)?);
	envelope.insert("rows".to_string(), JsonValue::Array(rows));
	Ok(JsonValue::Object(envelope))
}

pub fn resolve_response_json(result_sets: Vec<ResultSet>, unwrap: bool) -> Result<ResolvedResponse, String> {
	if result_sets.is_empty() {
		return Ok(json_response("[]".to_string()));
	}

	if has_body_column(&result_sets) {
		let result_set = result_sets.into_iter().next().unwrap();
		return Ok(json_response(render_body_column(result_set, unwrap)?));
	}

	Ok(json_response(render_result_set_rows(&result_sets, unwrap)?))
}

#[inline]
fn json_response(body: String) -> ResolvedResponse {
	ResolvedResponse {
		content_type: CONTENT_TYPE_JSON.to_string(),
		body,
	}
}

#[inline]
fn has_body_column(result_sets: &[ResultSet]) -> bool {
	result_sets.first().map(|f| f.layout.position("body").is_some()).unwrap_or(false)
}

#[inline]
fn render_body_column(result_set: ResultSet, unwrap: bool) -> Result<String, String> {
	let body_type = result_set
		.layout
		.columns()
		.iter()
		.find(|column| column.name == "body")
		.map(|column| column_type(&column.field_type))
		.ok_or_else(|| "column not found: body".to_string())?;
	let body_col: Vec<Value> = result_set.try_column("body").map_err(|e| e.to_string())?.collect();

	if body_type.value_type == ValueType::Utf8 {
		let values: Vec<String> = body_col
			.into_iter()
			.map(|value| match value {
				Value::Utf8(text) => text,
				_ => "none".to_string(),
			})
			.collect();
		if unwrap || values.len() == 1 {
			Ok(values.into_iter().next().unwrap())
		} else {
			Ok(format!("[{}]", values.join(", ")))
		}
	} else {
		let json_values: Vec<JsonValue> = body_col.iter().map(Value::to_json_value).collect();
		reifydb_assertions! {
			let len = json_values.len();
			assert!(
				len > 0,
				"render_body_column reached the non-utf8 branch with an empty body column, but the \
				 caller already established the result set is non-empty by detecting a body column on it; \
				 indexing json_values[0] would panic on a row_count={len} column"
			);
		}
		if unwrap {
			Ok(json_to_string(&json_values[0]).unwrap())
		} else {
			Ok(json_to_string(&json_values).unwrap())
		}
	}
}

fn row_value(value: Value) -> JsonValue {
	match &value {
		Value::None {
			..
		} => JsonValue::Null,
		_ => value.to_json_value(),
	}
}

fn result_set_types(result_set: &ResultSet) -> Result<JsonValue, String> {
	let mut types = Map::new();
	for column in data_columns(result_set) {
		types.insert(column.name.clone(), to_json(&column_type(&column.field_type)));
	}
	Ok(JsonValue::Object(types))
}

fn data_columns(result_set: &ResultSet) -> Vec<&LayoutColumn> {
	result_set.layout.columns().iter().filter(|column| column.name != SystemColumn::RowNumbers.name()).collect()
}

#[inline]
fn render_result_set_rows(result_sets: &[ResultSet], unwrap: bool) -> Result<String, String> {
	let json_result_sets = result_sets_to_json_rows(result_sets)?;

	if unwrap && json_result_sets.len() == 1 && json_result_sets[0].len() == 1 {
		return Ok(json_to_string(&json_result_sets[0][0]).unwrap());
	}

	let envelopes: Vec<JsonValue> = result_sets
		.iter()
		.zip(json_result_sets)
		.map(|(result_set, rows)| {
			let mut envelope = Map::new();
			envelope.insert("types".to_string(), result_set_types(result_set)?);
			envelope.insert("rows".to_string(), JsonValue::Array(rows));
			Ok(JsonValue::Object(envelope))
		})
		.collect::<Result<_, String>>()?;
	Ok(json_to_string(&envelopes).unwrap())
}

fn result_sets_to_json_rows(result_sets: &[ResultSet]) -> Result<Vec<Vec<JsonValue>>, String> {
	result_sets.iter().map(result_set_json_rows).collect()
}

fn result_set_json_rows(result_set: &ResultSet) -> Result<Vec<JsonValue>, String> {
	let numbers = result_set.layout.columns().iter().find(|column| column.name == SystemColumn::RowNumbers.name());
	let columns = data_columns(result_set);
	Ok(result_set
		.rows
		.iter()
		.map(|row| {
			let mut obj = Map::new();
			if let Some(Value::Uint64(rn)) = numbers.map(|column| row.value(column.slot)) {
				obj.insert(SystemColumn::RowNumbers.name().to_string(), JsonValue::from(rn));
			}
			for column in &columns {
				obj.insert(column.name.clone(), row_value(row.value(column.slot)));
			}
			JsonValue::Object(obj)
		})
		.collect())
}
