// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Deref;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	shape::RowFamily,
	view::{RowHeader, RowOverlayIndex, RowSlot},
};
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::{Constraint, TypeConstraint},
		dictionary::DictionaryId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use serde::{Deserialize, Serialize};

use crate::{
	interface::catalog::{id::column::ColumnId, property::ColumnProperty, view::View},
	internal_error,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Column {
	pub id: ColumnId,
	pub name: String,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnProperty>,
	pub index: ColumnIndex,
	pub auto_increment: bool,
	pub dictionary_id: Option<DictionaryId>,
}

impl Column {
	pub fn is_shown_as(&self, name: &str) -> bool {
		self.name == name || shown_name(&self.name, &self.constraint) == name
	}
}

pub fn shown_name<'a>(name: &'a str, constraint: &TypeConstraint) -> &'a str {
	match constraint.constraint() {
		Some(Constraint::SumType(_)) => name.strip_suffix("_tag").unwrap_or(name),
		_ => name,
	}
}

#[repr(transparent)]
#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnIndex(pub u8);

impl Deref for ColumnIndex {
	type Target = u8;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<u8> for ColumnIndex {
	fn eq(&self, other: &u8) -> bool {
		self.0.eq(other)
	}
}

impl From<ColumnIndex> for u8 {
	fn from(value: ColumnIndex) -> Self {
		value.0
	}
}

pub fn columns_layout(columns: &[Column], family: RowFamily) -> Result<RowLayout, ValueError> {
	source_layout(None, columns, &source_system_columns(family))
}

pub fn view_layout(view: &View) -> Result<RowLayout, ValueError> {
	columns_layout(view.columns(), view.storage_kind().row_family())
}

pub fn source_system_columns(family: RowFamily) -> Vec<SystemColumn> {
	SystemColumn::ALL
		.into_iter()
		.filter(|column| {
			matches!(column, SystemColumn::RowNumbers | SystemColumn::CommitVersion)
				|| family.system_columns().contains(column)
		})
		.collect()
}

pub fn source_layout(
	key: Option<(String, FieldType)>,
	columns: &[Column],
	system: &[SystemColumn],
) -> Result<RowLayout, ValueError> {
	let mut layout = Vec::with_capacity(columns.len() + system.len() + 1);
	let first_field = usize::from(key.is_some());
	let mut stamp = 0;
	if let Some((name, field_type)) = key {
		layout.push(LayoutColumn {
			name,
			field_type,
			slot: RowSlot::Overlay(RowOverlayIndex::try_from(stamp)?),
		});
		stamp += 1;
	}
	for (position, column) in columns.iter().enumerate() {
		let position = position + first_field;
		let index = u16::try_from(position)
			.map_err(|_| internal_error!("column {} is past what a row slot can name", position))?;
		let declared = column.constraint.get_type();
		let field_type = match column.dictionary_id {
			Some(id) => FieldType {
				value_type: ValueType::dictionary_id(TypeSpec::bare(declared)),
				optional: column.constraint.is_optional(),
				bytes_max: None,
				dictionary_id: Some(id),
				sumtype: None,
				none_only: false,
			},
			None => FieldType {
				value_type: declared,
				optional: column.constraint.is_optional(),
				bytes_max: None,
				dictionary_id: None,
				sumtype: match column.constraint.constraint() {
					Some(Constraint::SumType(id)) => Some(*id),
					_ => None,
				},
				none_only: false,
			},
		};
		layout.push(LayoutColumn {
			name: column.name.clone(),
			field_type,
			slot: RowSlot::Base {
				base: 0,
				index,
			},
		});
	}
	for column in system {
		let slot = match column {
			SystemColumn::RowNumbers | SystemColumn::Partitions | SystemColumn::CommitVersion => {
				let slot = RowSlot::Overlay(RowOverlayIndex::try_from(stamp)?);
				stamp += 1;
				slot
			}
			SystemColumn::Time => RowSlot::Header {
				base: 0,
				value: RowHeader::Time,
			},
			SystemColumn::Sequence => RowSlot::Header {
				base: 0,
				value: RowHeader::Sequence,
			},
		};
		layout.push(LayoutColumn {
			name: column.name().to_string(),
			field_type: FieldType {
				value_type: column.ty(),
				optional: false,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			},
			slot,
		});
	}
	Ok(RowLayout::new(layout))
}
