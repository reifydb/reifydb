// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	util::hex::encode,
	value::{Value, diff_type::DiffType, value_type::ValueType},
};
use serde_json::{Error, Value as JsonValue, to_string};

use crate::{
	frame::{Frame, column_type},
	json::{
		none_marker,
		types::{ResponseColumn, ResponseFrame},
		wire_type::WireColumnType,
	},
	tag::peel_options,
};

pub fn value_to_json(value: &Value, declared: &ValueType) -> JsonValue {
	let depth = peel_options(declared).1;
	match value {
		Value::None {
			inner,
		} => JsonValue::String(none_marker(depth.saturating_sub(peel_options(inner).1 + 1))),
		Value::Blob(b) => JsonValue::String(b.to_hex()),
		Value::Digest(digest) => JsonValue::String(format!("0x{}", encode(&digest.encode()))),
		Value::Any(inner)
			if matches!(
				peel_options(declared).0,
				ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)
			) =>
		{
			value_to_json(inner, declared)
		}
		Value::List(items) => {
			let elem_ty = match peel_options(declared).0 {
				ValueType::List(inner) => inner.as_ref(),
				_ => &ValueType::Any,
			};
			JsonValue::Array(items.iter().map(|item| value_to_json(item, elem_ty)).collect())
		}
		Value::Record(fields) => {
			let field_types: &[(String, ValueType)] = match peel_options(declared).0 {
				ValueType::Record(f) => f.as_slice(),
				_ => &[],
			};
			JsonValue::Object(
				fields.iter()
					.map(|(name, item)| {
						let field_ty = field_types
							.iter()
							.find(|(n, _)| n == name)
							.map(|(_, t)| t)
							.unwrap_or(&ValueType::Any);
						(name.clone(), value_to_json(item, field_ty))
					})
					.collect(),
			)
		}
		_ => JsonValue::String(value.to_string()),
	}
}

pub fn convert_frames(frames: &[Frame]) -> Result<Vec<ResponseFrame>, Error> {
	let mut result = Vec::new();

	for frame in frames {
		let mut columns = Vec::new();

		for column in frame.layout.columns() {
			let column_type = column_type(&column.field_type);
			let column_data: Vec<JsonValue> = frame
				.rows
				.iter()
				.map(|row| value_to_json(&row.value(column.slot), &column_type))
				.collect();

			columns.push(ResponseColumn {
				name: column.name.clone(),
				r#type: WireColumnType {
					value_type: column_type,
				},
				payload: column_data,
			});
		}

		result.push(ResponseFrame {
			op: frame.op.map(DiffType::as_u8),
			row_numbers: Vec::new(),
			created_at: Vec::new(),
			updated_at: Vec::new(),
			time: Vec::new(),
			columns,
		});
	}

	Ok(result)
}

pub fn frames_to_json(frames: &[Frame]) -> Result<String, Error> {
	let response_frames = convert_frames(frames)?;
	to_string(&response_frames)
}
