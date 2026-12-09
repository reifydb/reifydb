// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	frame::{Frame, column_type, encode::encode_frames, options::EncodeOptions},
	json::{none_marker, wire_type::to_json},
	row::layout::LayoutColumn,
};
use reifydb_value::{
	reifydb_assertions,
	value::{Value, diff_type::DiffType, system_columns::SystemColumn, value_type::ValueType},
};
use serde_json::{self, Map, Value as JsonValue, to_string as json_to_string};

pub const CONTENT_TYPE_JSON: &str = "application/vnd.reifydb.json";
pub const CONTENT_TYPE_FRAMES: &str = "application/vnd.reifydb.frames";
pub const CONTENT_TYPE_RBCF: &str = "application/vnd.reifydb.rbcf";

pub fn encode_frames_rbcf(frames: &[Frame]) -> Result<Vec<u8>, String> {
	encode_frames(frames, &EncodeOptions::fast()).map_err(|e| e.to_string())
}

pub struct ResolvedResponse {
	pub content_type: String,
	pub body: String,
}

pub fn resolve_change_json(frames: Vec<Frame>) -> Result<ResolvedResponse, String> {
	let envelopes: Vec<JsonValue> = frames.iter().map(change_envelope).collect::<Result<_, String>>()?;
	Ok(json_response(json_to_string(&envelopes).map_err(|e| e.to_string())?))
}

fn change_envelope(frame: &Frame) -> Result<JsonValue, String> {
	let rows = frame_json_rows(frame)?;

	let mut envelope = Map::new();
	if let Some(op) = frame.op {
		envelope.insert("op".to_string(), JsonValue::from(DiffType::as_u8(op)));
	}
	envelope.insert("types".to_string(), frame_types(frame)?);
	envelope.insert("rows".to_string(), JsonValue::Array(rows));
	Ok(JsonValue::Object(envelope))
}

pub fn resolve_response_json(frames: Vec<Frame>, unwrap: bool) -> Result<ResolvedResponse, String> {
	if frames.is_empty() {
		return Ok(json_response("[]".to_string()));
	}

	if has_body_column(&frames) {
		let frame = frames.into_iter().next().unwrap();
		return Ok(json_response(render_body_column(frame, unwrap)?));
	}

	Ok(json_response(render_frame_rows(&frames, unwrap)?))
}

#[inline]
fn json_response(body: String) -> ResolvedResponse {
	ResolvedResponse {
		content_type: CONTENT_TYPE_JSON.to_string(),
		body,
	}
}

#[inline]
fn has_body_column(frames: &[Frame]) -> bool {
	frames.first().map(|f| f.layout.position("body").is_some()).unwrap_or(false)
}

#[inline]
fn render_body_column(frame: Frame, unwrap: bool) -> Result<String, String> {
	let body_type = frame
		.layout
		.columns()
		.iter()
		.find(|column| column.name == "body")
		.map(|column| column_type(&column.field_type))
		.ok_or_else(|| "column not found: body".to_string())?;
	let body_col: Vec<Value> = frame.try_column("body").map_err(|e| e.to_string())?.collect();

	if *body_type.inner_type() == ValueType::Utf8 {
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
				 caller already established the frame is non-empty by detecting a body column on it; \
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

fn option_depth(ty: &ValueType) -> u32 {
	let mut depth = 0;
	let mut base = ty;
	while let ValueType::Option(inner) = base {
		depth += 1;
		base = inner;
	}
	depth
}

fn row_value(column_type: &ValueType, value: Value) -> JsonValue {
	match &value {
		Value::None {
			inner,
		} => {
			let wrapped = option_depth(column_type).saturating_sub(option_depth(inner) + 1);
			if wrapped == 0 {
				JsonValue::Null
			} else {
				JsonValue::String(none_marker(wrapped))
			}
		}
		_ => value.to_json_value(),
	}
}

fn frame_types(frame: &Frame) -> Result<JsonValue, String> {
	let mut types = Map::new();
	for column in data_columns(frame) {
		types.insert(column.name.clone(), to_json(&column_type(&column.field_type)));
	}
	Ok(JsonValue::Object(types))
}

fn data_columns(frame: &Frame) -> Vec<&LayoutColumn> {
	frame.layout.columns().iter().filter(|column| column.name != SystemColumn::RowNumbers.name()).collect()
}

#[inline]
fn render_frame_rows(frames: &[Frame], unwrap: bool) -> Result<String, String> {
	let json_frames = frames_to_json_rows(frames)?;

	if unwrap && json_frames.len() == 1 && json_frames[0].len() == 1 {
		return Ok(json_to_string(&json_frames[0][0]).unwrap());
	}

	let envelopes: Vec<JsonValue> = frames
		.iter()
		.zip(json_frames)
		.map(|(frame, rows)| {
			let mut envelope = Map::new();
			envelope.insert("types".to_string(), frame_types(frame)?);
			envelope.insert("rows".to_string(), JsonValue::Array(rows));
			Ok(JsonValue::Object(envelope))
		})
		.collect::<Result<_, String>>()?;
	Ok(json_to_string(&envelopes).unwrap())
}

fn frames_to_json_rows(frames: &[Frame]) -> Result<Vec<Vec<JsonValue>>, String> {
	frames.iter().map(frame_json_rows).collect()
}

fn frame_json_rows(frame: &Frame) -> Result<Vec<JsonValue>, String> {
	let numbers = frame.layout.columns().iter().find(|column| column.name == SystemColumn::RowNumbers.name());
	let columns: Vec<(&LayoutColumn, ValueType)> =
		data_columns(frame).into_iter().map(|column| (column, column_type(&column.field_type))).collect();
	Ok(frame
		.rows
		.iter()
		.map(|row| {
			let mut obj = Map::new();
			if let Some(Value::Uint64(rn)) = numbers.map(|column| row.value(column.slot)) {
				obj.insert(SystemColumn::RowNumbers.name().to_string(), JsonValue::from(rn));
			}
			for (column, column_type) in &columns {
				obj.insert(column.name.clone(), row_value(column_type, row.value(column.slot)));
			}
			JsonValue::Object(obj)
		})
		.collect())
}
