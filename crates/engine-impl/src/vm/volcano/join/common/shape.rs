// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{RowHeader, RowOverlayIndex, RowSlot},
};
use reifydb_flow::time_domain::JoinTime;
use reifydb_model::internal_error;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::vm::volcano::join::common::{JoinMode, JoinShape, user_columns};

pub(crate) struct JoinSides<'a> {
	pub left: &'a RowLayout,
	pub right: &'a RowLayout,
	pub alias: &'a Option<Fragment>,
	pub excluded_right: HashSet<usize>,
	pub mode: JoinMode,
	pub time: JoinTime,
}

struct Extents {
	left_bases: usize,
	left_overlay: usize,
	right_bases: usize,
	right_overlay: usize,
}

struct BoundColumns {
	names: Vec<String>,
	columns: Vec<LayoutColumn>,
	condition: Vec<LayoutColumn>,
}

struct QualifiedNames<'a> {
	prefix: &'a str,
	names: Vec<String>,
	taken: HashSet<String>,
}

impl JoinSides<'_> {
	pub(crate) fn bind(&self) -> Result<JoinShape, ValueError> {
		let extents = self.measure();
		let right_user = user_columns(self.right);
		let mut bound = self.bind_user_columns(&extents, &right_user)?;
		let right_values = self.list_right_values(&right_user);
		let times = self.pair_times();
		let next_overlay = self.next_overlay(&extents, &right_values);
		let row_numbers = self.left_has_row_numbers();
		self.bind_hidden_columns(&mut bound, times, next_overlay)?;
		let layout = RowLayout::new(bound.columns);
		let condition = RowLayout::new(bound.condition);
		let shape = JoinShape {
			layout,
			condition,
			mode: self.mode,
			left_bases: extents.left_bases,
			left_overlay: extents.left_overlay,
			right_bases: extents.right_bases,
			right_overlay: extents.right_overlay,
			right_values,
			row_numbers,
			times,
			time: self.time,
		};
		Ok(shape)
	}

	fn measure(&self) -> Extents {
		let (left_bases, left_overlay) = extent(self.left);
		let (right_bases, right_overlay) = extent(self.right);
		let right_bases = self.joined_bases(right_bases);
		Extents {
			left_bases,
			left_overlay,
			right_bases,
			right_overlay,
		}
	}

	fn joined_bases(&self, right_bases: usize) -> usize {
		match self.mode {
			JoinMode::Inner => right_bases,
			JoinMode::Left => 0,
		}
	}

	fn bind_user_columns(
		&self,
		extents: &Extents,
		right_user: &[&LayoutColumn],
	) -> Result<BoundColumns, ValueError> {
		let left_user = user_columns(self.left);
		let names = self.qualify_names(&left_user, right_user);
		let mut bound = BoundColumns::with_names(names);
		for column in left_user {
			bound.push_left(column);
		}
		let right_columns = right_user.iter();
		for (position, column) in right_columns.enumerate() {
			self.bind_right_column(extents, &mut bound, (position, column))?;
		}
		Ok(bound)
	}

	fn qualify_names(&self, left_user: &[&LayoutColumn], right_user: &[&LayoutColumn]) -> Vec<String> {
		let mut qualified = QualifiedNames {
			prefix: self.alias.as_ref().map(|alias| alias.text()).unwrap_or("other"),
			names: left_user.iter().map(|column| column.name.clone()).collect(),
			taken: left_user.iter().map(|column| column.name.clone()).collect(),
		};
		for (index, column) in right_user.iter().enumerate() {
			if self.excluded_right.contains(&index) {
				continue;
			}
			qualified.push(column);
		}
		qualified.names
	}

	fn bind_right_column(
		&self,
		extents: &Extents,
		bound: &mut BoundColumns,
		(position, column): (usize, &LayoutColumn),
	) -> Result<(), ValueError> {
		let slot = extents.shift(self.mode, column.slot, position)?;
		bound.condition.push(LayoutColumn {
			name: match self.alias {
				Some(alias) => format!("{}.{}", alias.text(), column.name),
				None => column.name.clone(),
			},
			field_type: column.field_type.clone(),
			slot,
		});
		if self.excluded_right.contains(&position) {
			return Ok(());
		}
		bound.columns.push(LayoutColumn {
			name: bound.names[bound.columns.len()].clone(),
			field_type: match self.mode {
				JoinMode::Inner => column.field_type.clone(),
				JoinMode::Left => FieldType {
					optional: true,
					..column.field_type.clone()
				},
			},
			slot,
		});
		Ok(())
	}

	fn list_right_values(&self, right_user: &[&LayoutColumn]) -> Vec<(RowSlot, ValueType)> {
		match self.mode {
			JoinMode::Inner => Vec::new(),
			JoinMode::Left => right_user
				.iter()
				.map(|column| (column.slot, column.field_type.value_type.clone()))
				.collect(),
		}
	}

	fn pair_times(&self) -> Option<(RowSlot, RowSlot)> {
		let left_time = self.left.position(SystemColumn::Time.name())?;
		let right_time = self.right.position(SystemColumn::Time.name())?;
		Some((self.left.columns()[left_time].slot, self.right.columns()[right_time].slot))
	}

	fn next_overlay(&self, extents: &Extents, right_values: &[(RowSlot, ValueType)]) -> usize {
		extents.left_overlay
			+ match self.mode {
				JoinMode::Inner => extents.right_overlay,
				JoinMode::Left => right_values.len(),
			}
	}

	fn left_has_row_numbers(&self) -> bool {
		self.left.position(SystemColumn::RowNumbers.name()).is_some()
	}

	fn bind_hidden_columns(
		&self,
		bound: &mut BoundColumns,
		times: Option<(RowSlot, RowSlot)>,
		first_overlay: usize,
	) -> Result<(), ValueError> {
		let mut next_overlay = first_overlay;
		for column in self.left.columns().iter().filter(|column| column.name.starts_with('#')) {
			let is_row_number = column.name == SystemColumn::RowNumbers.name();
			let is_merged_time = times.is_some() && column.name == SystemColumn::Time.name();
			if !is_row_number && !is_merged_time {
				bound.columns.push(column.clone());
				continue;
			}
			bound.columns.push(LayoutColumn {
				name: column.name.clone(),
				field_type: column.field_type.clone(),
				slot: RowSlot::Overlay(RowOverlayIndex::try_from(next_overlay)?),
			});
			next_overlay += 1;
		}
		Ok(())
	}
}

impl Extents {
	fn shift(&self, mode: JoinMode, slot: RowSlot, position: usize) -> Result<RowSlot, ValueError> {
		match (mode, slot) {
			(JoinMode::Left, _) => self.shift_overlay(position),
			(
				JoinMode::Inner,
				RowSlot::Base {
					base,
					index,
				},
			) => self.shift_base(base, index),
			(
				JoinMode::Inner,
				RowSlot::Header {
					base,
					value,
				},
			) => self.shift_header(base, value),
			(JoinMode::Inner, RowSlot::Overlay(index)) => self.shift_overlay_index(index),
		}
	}

	fn shift_base(&self, base: u8, index: u16) -> Result<RowSlot, ValueError> {
		let base = self.next_base(base)?;
		let shifted = RowSlot::Base {
			base,
			index,
		};
		Ok(shifted)
	}

	fn shift_header(&self, base: u8, value: RowHeader) -> Result<RowSlot, ValueError> {
		let base = self.next_base(base)?;
		let shifted = RowSlot::Header {
			base,
			value,
		};
		Ok(shifted)
	}

	fn next_base(&self, base: u8) -> Result<u8, ValueError> {
		let index = self.left_bases + usize::from(base);
		u8::try_from(index).map_err(|_| internal_error!("base {} is past what a row slot can name", index))
	}

	fn shift_overlay_index(&self, index: RowOverlayIndex) -> Result<RowSlot, ValueError> {
		let position = usize::from(index);
		self.shift_overlay(position)
	}

	fn shift_overlay(&self, position: usize) -> Result<RowSlot, ValueError> {
		Ok(RowSlot::Overlay(RowOverlayIndex::try_from(self.left_overlay + position)?))
	}
}

impl BoundColumns {
	fn with_names(names: Vec<String>) -> Self {
		Self {
			columns: Vec::with_capacity(names.len() + 2),
			condition: Vec::new(),
			names,
		}
	}

	fn push_left(&mut self, column: &LayoutColumn) {
		self.columns.push(LayoutColumn {
			name: self.names[self.columns.len()].clone(),
			field_type: column.field_type.clone(),
			slot: column.slot,
		});
		self.condition.push(column.clone());
	}
}

impl QualifiedNames<'_> {
	fn push(&mut self, column: &LayoutColumn) {
		let prefixed = format!("{}_{}", self.prefix, column.name);
		let mut name = prefixed.clone();
		let mut counter = 2;
		while self.taken.contains(&name) {
			name = format!("{}_{}", prefixed, counter);
			counter += 1;
		}
		self.taken.insert(name.clone());
		self.names.push(name);
	}
}

fn extent(layout: &RowLayout) -> (usize, usize) {
	layout.columns().iter().fold((0, 0), |(bases, overlay), column| match column.slot {
		RowSlot::Base {
			base,
			..
		}
		| RowSlot::Header {
			base,
			..
		} => (bases.max(usize::from(base) + 1), overlay),
		RowSlot::Overlay(index) => (bases, overlay.max(usize::from(index) + 1)),
	})
}
