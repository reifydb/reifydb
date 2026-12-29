// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use js_sys::{Array, JSON, Object, Reflect};
use reifydb_codec::{
	json::{to::convert_result_sets, types::ResponseColumn},
	result_set::ResultSet,
};
use reifydb_value::params::Params;
use serde_json::{Value as JsonValue, from_str as json_from_str, to_string as json_to_string};
use wasm_bindgen::prelude::*;
use web_sys::console;

use crate::error::JsError;

fn cell_to_js(payload: &JsonValue) -> Result<JsValue, JsValue> {
	match payload {
		JsonValue::String(s) => Ok(JsValue::from_str(s)),
		other => JSON::parse(&other.to_string())
			.map_err(|_| JsError::from_message("failed to parse cell payload")),
	}
}

fn type_to_js(column: &ResponseColumn) -> Result<JsValue, JsValue> {
	let json = json_to_string(&column.r#type).map_err(|e| JsError::from_error(&e))?;
	JSON::parse(&json).map_err(|_| JsError::from_message("failed to parse column type"))
}

pub fn result_sets_to_js(result_sets: &[ResultSet]) -> Result<JsValue, JsValue> {
	let response_result_sets =
		convert_result_sets(result_sets).map_err(|e| JsError::from_message(&e.to_string()))?;

	let js_array = Array::new();

	for response_result_set in &response_result_sets {
		let types = response_result_set
			.columns
			.iter()
			.map(type_to_js)
			.collect::<Result<Vec<JsValue>, JsValue>>()?;

		let row_count = response_result_set.columns.first().map_or(0, |c| c.payload.len());

		for row_idx in 0..row_count {
			let row_obj = Object::new();

			for (column, ty) in response_result_set.columns.iter().zip(&types) {
				let cell = Object::new();
				Reflect::set(&cell, &JsValue::from_str("type"), ty)?;
				Reflect::set(
					&cell,
					&JsValue::from_str("value"),
					&cell_to_js(&column.payload[row_idx])?,
				)?;
				Reflect::set(&row_obj, &JsValue::from_str(&column.name), &cell)?;
			}

			js_array.push(&row_obj);
		}
	}

	Ok(js_array.into())
}

pub fn parse_params(params_js: JsValue) -> Result<Params, JsValue> {
	if params_js.is_null() || params_js.is_undefined() {
		return Ok(Params::None);
	}

	let json_str = JSON::stringify(&params_js).map_err(|_| JsError::from_message("Failed to stringify params"))?;

	let json_str: String = json_str.into();

	let _json_value: JsonValue = json_from_str(&json_str).map_err(|e| JsError::from_error(&e))?;

	// TODO: Implement proper Params conversion
	Ok(Params::None)
}

#[allow(unused)]
pub fn log(message: &str) {
	console::log_1(&JsValue::from_str(message));
}

#[allow(unused)]
pub fn error(message: &str) {
	console::error_1(&JsValue::from_str(message));
}
