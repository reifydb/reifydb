// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::value::Value;

use crate::{
	error::{ExportError, RenderError},
	model::ObjectRows,
	render::{
		layout::{EnumColumn, LayoutColumn},
		value::render_value,
	},
};

pub fn render_inserts(
	qualified_object: &str,
	rows: &ObjectRows,
	batch_size: usize,
	layout: &[LayoutColumn],
) -> Result<String, ExportError> {
	if rows.rows.is_empty() {
		return Ok(String::new());
	}

	let index: HashMap<&str, usize> = rows.columns.iter().enumerate().map(|(i, name)| (name.as_str(), i)).collect();

	let batch = batch_size.max(1);
	let mut out = String::new();

	for chunk in rows.rows.chunks(batch) {
		out.push_str(&format!("INSERT {} [\n", qualified_object));
		for (i, row) in chunk.iter().enumerate() {
			out.push_str("  { ");
			for (j, column) in layout.iter().enumerate() {
				if j > 0 {
					out.push_str(", ");
				}
				match column {
					LayoutColumn::Plain(c) => {
						let rendered = match cell(&index, row, &c.name) {
							Some(value) => render_value(value).map_err(|e| {
								map_value_error(e, qualified_object, &c.name)
							})?,
							None => "none".to_string(),
						};
						out.push_str(&format!("{}: {}", c.name, rendered));
					}
					LayoutColumn::Enum(e) => {
						out.push_str(&render_enum_value(e, &index, row, qualified_object)?);
					}
				}
			}
			out.push_str(" }");
			if i + 1 < chunk.len() {
				out.push(',');
			}
			out.push('\n');
		}
		out.push_str("];\n");
	}

	Ok(out)
}

fn cell<'a>(index: &HashMap<&str, usize>, row: &'a [Value], name: &str) -> Option<&'a Value> {
	index.get(name).and_then(|&i| row.get(i))
}

fn render_enum_value(
	column: &EnumColumn,
	index: &HashMap<&str, usize>,
	row: &[Value],
	object: &str,
) -> Result<String, ExportError> {
	let variant = match cell(index, row, &column.logical_name).or_else(|| cell(index, row, &column.tag_column)) {
		None
		| Some(Value::None {
			..
		}) => return Ok(format!("{}: none", column.logical_name)),
		Some(Value::Enum(value, _)) => {
			column.variants.iter().find(|v| v.name == value.variant).ok_or_else(|| {
				ExportError::UnsupportedValue {
					object: object.to_string(),
					column: column.logical_name.clone(),
					value_type: format!("enum variant name {} outside its variants", value.variant),
				}
			})?
		}
		Some(Value::Uint8(tag)) => column.variants.iter().find(|v| v.tag == *tag).ok_or_else(|| {
			ExportError::UnresolvedReference {
				kind: "sumtype variant",
				id: *tag as u64,
				object: object.to_string(),
			}
		})?,
		Some(_) => {
			return Err(ExportError::UnsupportedValue {
				object: object.to_string(),
				column: column.logical_name.clone(),
				value_type: "enum (expected a variant name or a uint8 tag)".to_string(),
			});
		}
	};

	let name = render_value(&Value::Utf8(variant.name.clone()))
		.map_err(|e| map_value_error(e, object, &column.logical_name))?;
	let mut parts = vec![format!("{}: {}", column.logical_name, name)];
	for (field_name, physical) in &variant.fields {
		let rendered = match cell(index, row, physical) {
			Some(value) => render_value(value).map_err(|e| map_value_error(e, object, field_name))?,
			None => "none".to_string(),
		};
		parts.push(format!("{}: {}", physical, rendered));
	}
	Ok(parts.join(", "))
}

fn map_value_error(error: RenderError, object: &str, column: &str) -> ExportError {
	match error {
		RenderError::UnrepresentableText => ExportError::UnrepresentableText {
			object: object.to_string(),
			column: column.to_string(),
		},
		RenderError::NonFiniteFloat => ExportError::NonFiniteFloat {
			object: object.to_string(),
			column: column.to_string(),
		},
		RenderError::Unsupported(value_type) => ExportError::UnsupportedValue {
			object: object.to_string(),
			column: column.to_string(),
			value_type: value_type.to_string(),
		},
	}
}

#[cfg(test)]
mod tests;
