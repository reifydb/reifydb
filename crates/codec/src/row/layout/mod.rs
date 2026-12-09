// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		system_columns::SystemColumn,
		value_type::field::{FieldType, from_field, to_field},
	},
};
use smallvec::SmallVec;

use crate::row::view::{OVERLAY_INLINE_CAP, Row, RowOverlayIndex, RowSlot};

#[derive(Clone, Debug, PartialEq)]
pub struct LayoutColumn {
	pub name: String,
	pub field_type: FieldType,
	pub slot: RowSlot,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowLayout {
	columns: Vec<LayoutColumn>,
}

impl RowLayout {
	pub const fn empty() -> Self {
		Self {
			columns: Vec::new(),
		}
	}

	pub fn new(columns: Vec<LayoutColumn>) -> Self {
		Self {
			columns,
		}
	}

	pub fn overlay(columns: impl IntoIterator<Item = (String, FieldType)>) -> Result<Self, ValueError> {
		let columns = columns
			.into_iter()
			.enumerate()
			.map(|(index, (name, field_type))| {
				Ok(LayoutColumn {
					name,
					field_type,
					slot: RowSlot::Overlay(RowOverlayIndex::try_from(index)?),
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			columns,
		})
	}

	pub fn from_schema(schema: &Schema) -> Result<Self, ValueError> {
		let columns = schema
			.fields()
			.iter()
			.map(|field| Ok((field.name().clone(), from_field(field)?)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Self::overlay(columns)
	}

	pub fn user_schema(&self) -> SchemaRef {
		Arc::new(Schema::new(
			self.user_columns()
				.map(|column| to_field(&column.name, &column.field_type))
				.collect::<Vec<_>>(),
		))
	}

	pub fn columns(&self) -> &[LayoutColumn] {
		&self.columns
	}

	pub fn is_empty(&self) -> bool {
		self.columns.is_empty()
	}

	pub fn position(&self, name: &str) -> Option<usize> {
		self.columns.iter().position(|column| column.name == name)
	}

	pub fn user_columns(&self) -> impl Iterator<Item = &LayoutColumn> {
		self.columns.iter().filter(|column| SystemColumn::from_name(&column.name).is_none())
	}

	pub fn system_columns(&self) -> Vec<SystemColumn> {
		self.columns.iter().filter_map(|column| SystemColumn::from_name(&column.name)).collect()
	}

	pub fn with_system_columns(
		mut self,
		system: impl IntoIterator<Item = SystemColumn>,
	) -> Result<Self, ValueError> {
		let mut next = self.columns.iter().filter(|column| matches!(column.slot, RowSlot::Overlay(_))).count();
		for column in system {
			self.columns.push(LayoutColumn {
				name: column.name().to_string(),
				field_type: FieldType {
					value_type: Some(column.ty()),
					..FieldType::default()
				},
				slot: RowSlot::Overlay(RowOverlayIndex::try_from(next)?),
			});
			next += 1;
		}
		Ok(self)
	}

	pub fn values(&self, row: &Row) -> SmallVec<[Value; OVERLAY_INLINE_CAP]> {
		self.columns.iter().map(|column| row.value(column.slot)).collect()
	}
}

#[cfg(test)]
mod tests;
