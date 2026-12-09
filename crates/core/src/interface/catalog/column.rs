// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Deref;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{RowHeader, RowOverlayIndex, RowSlot},
};
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::{Constraint, TypeConstraint},
		dictionary::DictionaryId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use serde::{Deserialize, Serialize};

use crate::{
	interface::catalog::{id::column::ColumnId, property::ColumnProperty},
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

pub fn source_layout(columns: &[Column], system: &[SystemColumn]) -> Result<RowLayout, ValueError> {
	let mut layout = Vec::with_capacity(columns.len() + system.len());
	for (position, column) in columns.iter().enumerate() {
		let index = u16::try_from(position)
			.map_err(|_| internal_error!("column {} is past what a row slot can name", position))?;
		let declared = column.constraint.get_type();
		let field_type = match column.dictionary_id {
			Some(id) => FieldType {
				value_type: Some(match declared {
					ValueType::Option(_) => ValueType::Option(Box::new(ValueType::DictionaryId)),
					_ => ValueType::DictionaryId,
				}),
				dictionary_id: Some(id),
				..FieldType::default()
			},
			None => FieldType {
				value_type: Some(declared),
				sumtype: match column.constraint.constraint() {
					Some(Constraint::SumType(id)) => Some(*id),
					_ => None,
				},
				..FieldType::default()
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
	let mut stamp = 0;
	for column in system {
		let slot = match column {
			SystemColumn::RowNumbers | SystemColumn::Partitions | SystemColumn::CommitVersion => {
				let slot = RowSlot::Overlay(RowOverlayIndex::try_from(stamp)?);
				stamp += 1;
				slot
			}
			SystemColumn::CreatedAt => RowSlot::Header {
				base: 0,
				value: RowHeader::CreatedAt,
			},
			SystemColumn::UpdatedAt => RowSlot::Header {
				base: 0,
				value: RowHeader::UpdatedAt,
			},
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
				value_type: Some(column.ty()),
				..FieldType::default()
			},
			slot,
		});
	}
	Ok(RowLayout::new(layout))
}
