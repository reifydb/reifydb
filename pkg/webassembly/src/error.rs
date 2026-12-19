// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use js_sys::{Error as JsErrorObject, JSON, Reflect};
use reifydb_value::{error::ValueError, fragment::sources::WithSources};
use serde_json::{Value as JsonValue, json, to_string as json_to_string, to_value};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub struct JsError {
	message: String,
}

impl JsError {
	pub fn from_error<E: Display>(error: &E) -> JsValue {
		let message = error.to_string();
		JsValue::from_str(&message)
	}

	pub fn from_message(message: &str) -> JsValue {
		JsValue::from_str(message)
	}

	pub fn from_diagnostic(error: &ValueError) -> JsValue {
		let js_error = JsErrorObject::new(&error.to_string());
		let carried = to_value(&WithSources {
			value: &**error,
		})
		.expect("failed to serialize diagnostic to json");
		let json = json_to_string(&readable(carried)).expect("failed to serialize diagnostic to json");
		let diagnostic = JSON::parse(&json).expect("failed to parse diagnostic json");
		Reflect::set(&js_error, &JsValue::from_str("diagnostic"), &diagnostic)
			.expect("failed to set diagnostic on error");
		js_error.into()
	}
}

fn readable(carried: JsonValue) -> JsonValue {
	let sources: Vec<String> = carried["sources"]
		.as_array()
		.expect("diagnostic json carries its sources")
		.iter()
		.map(|source| source.as_str().expect("a diagnostic source is text").to_string())
		.collect();
	let mut diagnostic = carried["value"].clone();
	resolve(&mut diagnostic, &sources);
	diagnostic
}

fn resolve(diagnostic: &mut JsonValue, sources: &[String]) {
	if let Some(statement) = diagnostic.get_mut("fragment").and_then(|fragment| fragment.get_mut("Statement")) {
		let source = &sources
			[statement["source_id"].as_u64().expect("a statement fragment has a source id") as usize];
		let start =
			statement["range"]["start"].as_u64().expect("a statement fragment has a range start") as usize;
		let end = statement["range"]["end"].as_u64().expect("a statement fragment has a range end") as usize;
		let text = source.get(start..end).expect("a statement fragment range lies inside its source");
		*statement = json!({ "text": text, "line": statement["line"], "column": statement["column"] });
	}
	if let Some(cause) = diagnostic.get_mut("cause").filter(|cause| cause.is_object()) {
		resolve(cause, sources);
	}
}

#[wasm_bindgen]
impl JsError {
	#[wasm_bindgen(getter)]
	pub fn message(&self) -> String {
		self.message.clone()
	}
}
