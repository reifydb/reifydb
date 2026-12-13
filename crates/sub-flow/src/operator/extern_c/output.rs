// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, str::from_utf8};

use reifydb_codec::row::{
	layout::RowLayout,
	shape::{RowFamily, RowShape, RowShapeField},
	view::Row,
	wire::encode_shape,
};
use reifydb_core::internal_err;
use reifydb_extension::callbacks::extern_c::builder::EmittedRows;
use reifydb_sdk::{
	common::extern_c::wire::buffer::ExternCBuffer, error::SdkError,
	flow::operator::extern_c::binding::marshal::field_constraint,
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value, datetime::DateTime, dictionary::DictionaryId, system_columns::SystemColumn,
		value_type::ValueType,
	},
};
use smallvec::SmallVec;

pub(crate) struct OutputShape {
	layout: RowLayout,
	shape: RowShape,
	bytes: Vec<u8>,
}

impl OutputShape {
	pub(crate) fn new(layout: RowLayout, id_types: &HashMap<DictionaryId, ValueType>) -> Result<Self, ValueError> {
		let fields = layout
			.user_columns()
			.map(|column| {
				Ok(RowShapeField::new(
					column.name.clone(),
					field_constraint(&column.name, &column.field_type, id_types)?,
				))
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let shape = RowShape::new(RowFamily::Operator, fields);
		let bytes = encode_shape(&shape).map_err(|err| SdkError::Other(err.to_string()))?;
		Ok(Self {
			layout,
			shape,
			bytes,
		})
	}

	pub(crate) fn buffer(&self) -> ExternCBuffer {
		ExternCBuffer {
			ptr: self.bytes.as_ptr(),
			len: self.bytes.len(),
			cap: 0,
		}
	}

	pub(crate) fn rows(&self, rows: &EmittedRows, at: DateTime) -> Result<Vec<Row>, ValueError> {
		(0..rows.len()).map(|index| self.row(rows, index, at)).collect()
	}

	fn row(&self, rows: &EmittedRows, index: usize, at: DateTime) -> Result<Row, ValueError> {
		let bytes = rows.row(index);
		check_row(&self.shape, bytes)?;
		let values = self
			.layout
			.columns()
			.iter()
			.map(|column| match SystemColumn::from_name(&column.name) {
				Some(SystemColumn::RowNumbers) => Value::Uint64(rows.row_numbers[index]),
				Some(SystemColumn::CreatedAt | SystemColumn::UpdatedAt) => Value::DateTime(at),
				Some(SystemColumn::Time) => Value::DateTime(DateTime::from_nanos(rows.times[index])),
				Some(_) => Value::none_of(column.field_type.value_type.clone()),
				None => match self.shape.find_field_index(&column.name) {
					Some(field) if self.shape.is_defined(bytes, field) => {
						self.shape.get_value(bytes, field)
					}
					_ => Value::none_of(column.field_type.value_type.clone()),
				},
			})
			.collect();
		Ok(Row::new(SmallVec::new(), values))
	}
}

pub(crate) fn check_row(shape: &RowShape, row: &[u8]) -> Result<(), ValueError> {
	if row.len() < shape.total_static_size() {
		return internal_err!(
			"extern-C operator emitted a {} byte row, short of the {} byte static section",
			row.len(),
			shape.total_static_size()
		);
	}
	for (index, field) in shape.fields().iter().enumerate() {
		let field_type = field.constraint.get_type();
		let dynamic = matches!(
			&field_type,
			ValueType::Utf8 | ValueType::Blob | ValueType::Any | ValueType::Digest { .. }
		);
		if !dynamic || !shape.is_defined(row, index) {
			continue;
		}
		let at = field.offset as usize;
		let offset = u32::from_le_bytes([row[at], row[at + 1], row[at + 2], row[at + 3]]) as usize;
		let len = u32::from_le_bytes([row[at + 4], row[at + 5], row[at + 6], row[at + 7]]) as usize;
		let start = shape.dynamic_section_start() + offset;
		let Some(cell) = start.checked_add(len).and_then(|end| row.get(start..end)) else {
			return internal_err!("extern-C operator emitted field {} past the end of its row", field.name);
		};
		if field_type == ValueType::Utf8 && from_utf8(cell).is_err() {
			return internal_err!("extern-C operator emitted field {} as invalid utf8", field.name);
		}
	}
	Ok(())
}
