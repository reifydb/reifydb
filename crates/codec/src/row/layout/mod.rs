// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::Iter;

#[cfg(reifydb_assertions)]
use reifydb_value::value::value_type::ValueType;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		system_columns::SystemColumn,
		value_type::field::{FieldType, enum_position, is_sumtype_tag_type},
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

	pub fn columns(&self) -> &[LayoutColumn] {
		&self.columns
	}

	pub fn insert(&mut self, index: usize, column: LayoutColumn) {
		self.columns.insert(index, column);
	}

	pub fn is_empty(&self) -> bool {
		self.columns.is_empty()
	}

	pub fn position(&self, name: &str) -> Option<usize> {
		self.columns.iter().position(|column| column.name == name)
	}

	pub fn resolve(&self, name: &str) -> Option<usize> {
		self.position(name).or_else(|| self.enum_position(name))
	}

	pub fn enum_position(&self, name: &str) -> Option<usize> {
		if self.position(name).is_some() {
			return None;
		}
		let columns = self.columns.iter().map(|column| (column.name.as_str(), &column.field_type));
		enum_position(columns, |found| found == name)
	}

	pub fn enum_column(&self, name: &str) -> Option<&LayoutColumn> {
		self.enum_position(name).map(|index| &self.columns[index])
	}

	pub fn shown_enum_column(&self, name: &str) -> Option<&LayoutColumn> {
		match self.position(name) {
			Some(index) => Some(&self.columns[index])
				.filter(|column| is_sumtype_tag_type(&column.field_type) && !name.ends_with("_tag")),
			None => self.enum_column(name),
		}
	}

	pub fn user_columns(&self) -> UserColumns<'_> {
		UserColumns {
			columns: self.columns.iter(),
		}
	}

	pub fn user_layout(&self) -> Result<RowLayout, ValueError> {
		Self::overlay(self.user_columns().map(|column| (column.name.clone(), column.field_type.clone())))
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
					value_type: column.ty(),
					optional: false,
					bytes_max: None,
					dictionary_id: None,
					sumtype: None,
					none_only: false,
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

	#[cfg(reifydb_assertions)]
	pub fn assert_rows(&self, rows: &[Row]) {
		for row in rows {
			for (column, value) in self.columns.iter().zip(self.values(row)) {
				let declared = &column.field_type.value_type;
				if let Value::None {
					inner,
				} = &value
				{
					assert!(
						*declared == ValueType::Any || inner == declared,
						"column {} of type {:?} holds a none of {:?}",
						column.name,
						declared,
						inner
					);
				}
			}
		}
	}
}

pub struct UserColumns<'layout> {
	columns: Iter<'layout, LayoutColumn>,
}

impl<'layout> Iterator for UserColumns<'layout> {
	type Item = &'layout LayoutColumn;

	fn next(&mut self) -> Option<&'layout LayoutColumn> {
		self.columns.find(|column| SystemColumn::from_name(&column.name).is_none())
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.columns.size_hint();
		(0, upper)
	}
}

#[cfg(test)]
mod tests;
