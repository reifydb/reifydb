// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	util::hex::encode,
	value::{
		Value,
		change_op::ChangeOp,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use serde_json::{Error, Value as JsonValue, to_string};

use crate::{
	json::{
		none_marker,
		types::{ResponseColumn, ResponseResultSet},
		wire_type::WireColumnType,
	},
	result_set::{ResultSet, column_type},
};

pub fn value_to_json(value: &Value, declared: &TypeSpec) -> JsonValue {
	match value {
		Value::None {
			..
		} => JsonValue::String(none_marker()),
		Value::Blob(b) => JsonValue::String(b.to_hex()),
		Value::Digest(digest) => JsonValue::String(format!("0x{}", encode(&digest.encode()))),
		Value::Any(inner)
			if matches!(
				declared.value_type,
				ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)
			) =>
		{
			value_to_json(inner, declared)
		}
		Value::List(items, element) => {
			let element = &**element;
			JsonValue::Array(items.iter().map(|item| value_to_json(item, &element)).collect())
		}
		Value::Record(fields, types) => {
			let field_types = &**types;
			JsonValue::Object(
				fields.iter()
					.enumerate()
					.map(|(index, (name, item))| {
						let field_ty = field_types
							.get(index)
							.filter(|(n, _)| n == name)
							.or_else(|| field_types.iter().find(|(n, _)| n == name))
							.map(|(_, t)| t)
							.unwrap_or_else(|| {
								panic!("record field {name} is not in its own type")
							});
						(name.clone(), value_to_json(item, field_ty))
					})
					.collect(),
			)
		}
		_ => JsonValue::String(value.to_string()),
	}
}

pub fn convert_result_sets(result_sets: &[ResultSet]) -> Result<Vec<ResponseResultSet>, Error> {
	let mut result = Vec::new();

	for result_set in result_sets {
		let mut columns = Vec::new();

		for column in result_set.layout.columns() {
			let column_type = column_type(&column.field_type);
			let column_data: Vec<JsonValue> = result_set
				.rows
				.iter()
				.map(|row| value_to_json(&row.value(column.slot), &column_type))
				.collect();

			columns.push(ResponseColumn {
				name: column.name.clone(),
				r#type: WireColumnType {
					type_spec: column_type,
				},
				payload: column_data,
			});
		}

		result.push(ResponseResultSet {
			op: result_set.op.map(ChangeOp::as_u8),
			columns,
		});
	}

	Ok(result)
}

pub fn result_sets_to_json(result_sets: &[ResultSet]) -> Result<String, Error> {
	let response_result_sets = convert_result_sets(result_sets)?;
	to_string(&response_result_sets)
}
