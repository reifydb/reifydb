// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod names;

use std::{
	fmt::{self, Debug, Formatter},
	slice::Iter,
	sync::OnceLock,
};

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

use crate::row::{
	layout::names::{is_sorted, named, sort_by_name},
	view::{OVERLAY_INLINE_CAP, Row, RowOverlayIndex, RowSlot},
};

const UNSORTED_MAX: usize = 512;

#[derive(Clone, Debug, PartialEq)]
pub struct LayoutColumn {
	pub name: String,
	pub field_type: FieldType,
	pub slot: RowSlot,
}

#[derive(Clone, Default)]
pub struct RowLayout {
	columns: Vec<LayoutColumn>,
	sorted: OnceLock<Box<[u32]>>,
}

impl Debug for RowLayout {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.debug_struct("RowLayout").field("columns", &self.columns).finish()
	}
}

impl PartialEq for RowLayout {
	fn eq(&self, other: &Self) -> bool {
		self.columns == other.columns
	}
}

impl RowLayout {
	pub const fn empty() -> Self {
		Self {
			columns: Vec::new(),
			sorted: OnceLock::new(),
		}
	}

	pub fn new(columns: Vec<LayoutColumn>) -> Self {
		Self {
			columns,
			sorted: OnceLock::new(),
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
		Ok(Self::new(columns))
	}

	pub fn columns(&self) -> &[LayoutColumn] {
		&self.columns
	}

	pub fn insert(&mut self, index: usize, column: LayoutColumn) {
		self.columns.insert(index, column);
		let is_scanned = self.sorted.get().is_some_and(|sorted| {
			index >= sorted.len() && self.columns.len() - sorted.len() <= UNSORTED_MAX
		});
		if !is_scanned {
			self.sorted = OnceLock::new();
		}
	}

	pub fn is_empty(&self) -> bool {
		self.columns.is_empty()
	}

	pub fn position(&self, name: &str) -> Option<usize> {
		let (sorted, unsorted) = self.split_sorted();
		let start = self.columns.len() - unsorted.len();
		self.named(sorted, name)
			.first()
			.map(|index| *index as usize)
			.or_else(|| unsorted.iter().position(|column| column.name == name).map(|index| start + index))
	}

	pub fn last_user_column(&self, name: &str) -> Option<&LayoutColumn> {
		if SystemColumn::from_name(name).is_some() {
			return None;
		}
		let (sorted, unsorted) = self.split_sorted();
		unsorted.iter()
			.rfind(|column| column.name == name)
			.or_else(|| self.named(sorted, name).last().map(|index| &self.columns[*index as usize]))
	}

	pub fn tag_position(&self, name: &str) -> Option<usize> {
		let (sorted, unsorted) = self.split_sorted();
		let start = self.columns.len() - unsorted.len();
		let tag = match sorted.is_empty() {
			true => None,
			false => self
				.named(sorted, &format!("{name}_tag"))
				.iter()
				.map(|index| *index as usize)
				.find(|index| is_sumtype_tag_type(&self.columns[*index].field_type)),
		};
		let columns = unsorted.iter().map(|column| (column.name.as_str(), &column.field_type));
		tag.or_else(|| enum_position(columns, |found| found == name).map(|index| start + index))
	}

	fn split_sorted(&self) -> (&[u32], &[LayoutColumn]) {
		if !is_sorted(self.columns.len()) {
			return (&[], &self.columns);
		}
		let sorted = self
			.sorted
			.get_or_init(|| sort_by_name(self.columns.len(), |index| self.columns[index].name.as_str()));
		(sorted, &self.columns[sorted.len()..])
	}

	fn named<'s>(&self, sorted: &'s [u32], name: &str) -> &'s [u32] {
		named(sorted, |index| self.columns[index].name.as_str(), name)
	}

	pub fn resolve(&self, name: &str) -> Option<usize> {
		self.position(name).or_else(|| self.enum_position(name))
	}

	pub fn enum_position(&self, name: &str) -> Option<usize> {
		if self.position(name).is_some() {
			return None;
		}
		self.tag_position(name)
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
			self.insert(
				self.columns.len(),
				LayoutColumn {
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
				},
			);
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

pub fn border_layout(layout: &RowLayout) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(layout.columns().iter().map(|column| (column.name.clone(), column.field_type.clone())))
}

pub fn rows_layout(layout: &RowLayout, rows: &[Row]) -> Result<RowLayout, ValueError> {
	let bare = rows.first().is_some_and(|row| row.bases().is_empty());
	let slotted = layout.columns().iter().any(|column| !matches!(column.slot, RowSlot::Overlay(_)));
	match bare && slotted {
		true => border_layout(layout),
		false => Ok(layout.clone()),
	}
}

#[cfg(test)]
mod tests;
