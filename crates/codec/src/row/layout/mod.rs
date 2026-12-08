// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	value::{Value, system_columns::SystemColumn, value_type::field::FieldType},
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

	pub fn values(&self, row: &Row) -> SmallVec<[Value; OVERLAY_INLINE_CAP]> {
		self.columns.iter().map(|column| row.value(column.slot)).collect()
	}
}

#[cfg(test)]
mod tests;
