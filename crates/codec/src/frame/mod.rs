// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod cell_width;
pub mod decode;
pub mod encode;
pub mod encoding;
pub mod enum_names;
pub mod extract;
pub mod format;
pub mod from_frame;
pub mod heuristics;
pub mod options;
pub mod row;

use std::{
	fmt::{self, Display, Formatter},
	sync::Arc,
};

use cell_width::CellWidth;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	util::{
		float_format::{format_f32, format_f64},
		unicode::UnicodeWidthStr,
	},
	value::{
		Value,
		diff_type::DiffType,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};

#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
	pub layout: Arc<RowLayout>,
	pub rows: Vec<Row>,
	pub op: Option<DiffType>,
}

impl Frame {
	pub fn new(layout: &RowLayout, rows: Vec<Row>) -> Result<Self, ValueError> {
		let mut columns = layout
			.user_columns()
			.map(|column| {
				Ok(LayoutColumn {
					name: column.name.clone(),
					field_type: user_field(column, &rows)?,
					slot: column.slot,
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let mut system: Vec<(SystemColumn, &LayoutColumn)> = layout
			.columns()
			.iter()
			.filter_map(|column| SystemColumn::from_name(&column.name).map(|system| (system, column)))
			.filter(|(_, column)| {
				rows.is_empty() || rows.iter().any(|row| !is_none(&row.value(column.slot)))
			})
			.collect();
		system.sort_by_key(|(system, _)| SystemColumn::ALL.iter().position(|other| other == system));
		for (system, column) in system {
			let holds_nones = rows.iter().any(|row| is_none(&row.value(column.slot)));
			columns.push(LayoutColumn {
				name: column.name.clone(),
				field_type: FieldType {
					value_type: Some(match holds_nones {
						true => ValueType::Option(Box::new(system.ty())),
						false => system.ty(),
					}),
					..FieldType::default()
				},
				slot: column.slot,
			});
		}
		Ok(Self {
			layout: Arc::new(RowLayout::new(columns)),
			rows,
			op: None,
		})
	}

	pub fn with_op(mut self, op: DiffType) -> Self {
		self.op = Some(op);
		self
	}

	pub fn to_rows(&self) -> Vec<Vec<(String, Value)>> {
		self.rows
			.iter()
			.map(|row| {
				self.layout
					.columns()
					.iter()
					.map(|column| (column.name.clone(), row.value(column.slot)))
					.collect()
			})
			.collect()
	}
}

pub(crate) fn base_type(field_type: &FieldType) -> ValueType {
	match field_type.value_type.as_ref().map(ValueType::inner_type) {
		None => ValueType::Any,
		Some(ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)) => {
			field_type.declared_type.clone().unwrap_or(ValueType::Any)
		}
		Some(value_type) => value_type.clone(),
	}
}

pub fn column_type(field_type: &FieldType) -> ValueType {
	let base = base_type(field_type);
	match field_type.value_type {
		_ if base == ValueType::Any => base,
		None | Some(ValueType::Option(_)) => ValueType::Option(Box::new(base)),
		Some(_) => base,
	}
}

fn is_none(value: &Value) -> bool {
	matches!(value, Value::None { .. })
}

fn user_field(column: &LayoutColumn, rows: &[Row]) -> Result<FieldType, ValueError> {
	let declared = &column.field_type;
	let field_type = match declared.value_type.as_ref().map(ValueType::inner_type) {
		None | Some(ValueType::Any) => resolved_field(column, rows)?,
		Some(ValueType::Enum(_)) => FieldType {
			value_type: declared.value_type.clone(),
			..FieldType::default()
		},
		Some(_) => declared.clone(),
	};
	let holds_nones = rows.iter().any(|row| is_none(&row.value(column.slot)));
	Ok(match holds_nones {
		true => optional_field(field_type),
		false => field_type,
	})
}

fn resolved_field(column: &LayoutColumn, rows: &[Row]) -> Result<FieldType, ValueError> {
	let mut found: Option<ValueType> = None;
	for row in rows {
		let value_type = match row.value(column.slot) {
			Value::None {
				..
			} => continue,
			Value::Enum(_) => ValueType::Utf8,
			value => value.get_type(),
		};
		match &found {
			None => found = Some(value_type),
			Some(known) if *known == value_type => {}
			Some(known) => {
				return Err(ValueError(Box::new(Diagnostic {
					code: "INTERNAL_ERROR".to_string(),
					message: format!(
						"column {} declared any holds {} and {} values",
						column.name, known, value_type
					),
					..Diagnostic::default()
				})));
			}
		}
	}
	Ok(found.map(FieldType::from).unwrap_or_default())
}

fn optional_field(field_type: FieldType) -> FieldType {
	FieldType {
		value_type: field_type.value_type.clone().map(|value_type| match value_type {
			ValueType::Option(_) | ValueType::Any => value_type,
			bare => ValueType::Option(Box::new(bare)),
		}),
		..field_type
	}
}

pub fn cell_text(value: &Value) -> String {
	match value {
		Value::None {
			..
		} => "none".to_string(),
		Value::Float32(value) => format_f32(value.value()),
		Value::Float64(value) => format_f64(value.value()),
		Value::Enum(value) => value.variant.clone(),
		other => other.to_string(),
	}
}

fn escape_control_chars(s: &str) -> String {
	s.replace('\n', "\\n").replace('\t', "\\t")
}

fn centered(width: usize, content: &str) -> String {
	let pad = width - content.width();
	let l = pad / 2;
	let r = pad - l;
	format!(" {:l$}{}{:r$} ", "", content, "")
}

impl Display for Frame {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		let mut columns: Vec<&LayoutColumn> = self.layout.columns().iter().collect();
		if let Some(index) = columns.iter().position(|column| column.name == SystemColumn::RowNumbers.name()) {
			let rownum = columns.remove(index);
			columns.insert(0, rownum);
		}

		let cells: Vec<Vec<String>> = self
			.rows
			.iter()
			.map(|row| {
				columns.iter()
					.map(|column| escape_control_chars(&cell_text(&row.value(column.slot))))
					.collect()
			})
			.collect();

		let mut col_widths: Vec<usize> = Vec::new();

		for (col_idx, column) in columns.iter().enumerate() {
			let header_width = escape_control_chars(&column.name).width();
			let mut val_width_max = CellWidth::new(0);
			for row in &cells {
				val_width_max = val_width_max.max(CellWidth::new(row[col_idx].width()));
			}
			col_widths.push(header_width.max(val_width_max.width()));
		}

		for w in &mut col_widths {
			*w += 2;
		}

		let sep: String = if col_widths.is_empty() {
			"++".to_string()
		} else {
			col_widths.iter().map(|w| format!("+{}", "-".repeat(*w + 2))).collect::<String>() + "+"
		};

		writeln!(f, "{}", sep)?;

		let mut header_parts = Vec::new();
		for (col_idx, column) in columns.iter().enumerate() {
			header_parts.push(centered(col_widths[col_idx], &escape_control_chars(&column.name)));
		}
		writeln!(f, "|{}|", header_parts.join("|"))?;
		writeln!(f, "{}", sep)?;

		for row in &cells {
			let row_parts: Vec<String> = row
				.iter()
				.enumerate()
				.map(|(col_idx, value)| centered(col_widths[col_idx], value))
				.collect();
			writeln!(f, "|{}|", row_parts.join("|"))?;
		}

		writeln!(f, "{}", sep)
	}
}
