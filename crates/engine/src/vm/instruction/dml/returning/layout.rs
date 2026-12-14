// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	layout::LayoutColumn,
	shape::RowShape,
	view::{RowHeader, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	interface::catalog::{column::Column, dictionary::Dictionary},
	internal_err, internal_error,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, system_columns::SystemColumn, value_type::field::FieldType},
};

use super::{Image, PreImage};

pub(crate) struct ImageField {
	name: String,
	field_type: FieldType,
	dictionary: Option<Dictionary>,
}

impl ImageField {
	pub(crate) fn dictionary(&self) -> Option<&Dictionary> {
		self.dictionary.as_ref()
	}

	pub(crate) fn field_type(&self) -> &FieldType {
		&self.field_type
	}

	pub(crate) fn none(&self) -> Value {
		Value::none_of(self.field_type.value_type.clone())
	}

	fn optional_type(&self) -> FieldType {
		match self.field_type.optional {
			true => self.field_type.clone(),
			false => FieldType {
				optional: true,
				..FieldType::from(self.field_type.value_type.clone())
			},
		}
	}

	fn slot(&self, base: u8, index: usize, overlays: &mut OverlaySlots) -> Result<RowSlot, ValueError> {
		match self.dictionary {
			Some(_) => overlays.take(),
			None => base_slot(base, index),
		}
	}
}

#[derive(Default)]
struct OverlaySlots {
	taken: usize,
}

impl OverlaySlots {
	fn take(&mut self) -> Result<RowSlot, ValueError> {
		let slot = RowSlot::Overlay(RowOverlayIndex::try_from(self.taken)?);
		self.taken += 1;
		Ok(slot)
	}

	fn take_for_system(&mut self, column: SystemColumn) -> Result<RowSlot, ValueError> {
		match header_slot(column) {
			Some(slot) => Ok(slot),
			None => self.take(),
		}
	}
}

pub(crate) fn read_image_fields(
	catalog: &Catalog,
	transaction: &mut Transaction<'_>,
	shape: &RowShape,
	columns: &[Column],
) -> Result<Vec<ImageField>, ValueError> {
	let mut fields = Vec::with_capacity(columns.len());
	for field in shape.fields().iter().take(columns.len()) {
		let column = columns.iter().find(|column| column.name == field.name);
		let dictionary = match column.and_then(|column| column.dictionary_id) {
			Some(id) => catalog.find_dictionary(transaction, id)?,
			None => None,
		};
		let constraint = match (&dictionary, column) {
			(Some(_), Some(column)) => &column.constraint,
			_ => &field.constraint,
		};
		fields.push(ImageField {
			name: field.name.clone(),
			field_type: FieldType {
				optional: constraint.is_optional(),
				..FieldType::from(constraint.get_type())
			},
			dictionary,
		});
	}
	Ok(fields)
}

pub(crate) fn system_columns(posts: &[Image]) -> Result<Vec<SystemColumn>, ValueError> {
	let Some(first) = posts.first() else {
		return Ok(Vec::new());
	};
	let mut system = vec![SystemColumn::RowNumbers];
	let carried = first.shape.family().system_columns();
	for column in [SystemColumn::CreatedAt, SystemColumn::UpdatedAt] {
		if carried.contains(&column) {
			system.push(column);
		}
	}
	let stamped = posts.iter().filter(|post| post.shape.time(&post.bytes).is_some()).count();
	match stamped {
		0 => {}
		stamped if stamped == posts.len() => system.push(SystemColumn::Time),
		stamped => {
			return internal_err!(
				"{} of {} rows carry a {} stamp",
				stamped,
				posts.len(),
				SystemColumn::Time
			);
		}
	}
	if carried.contains(&SystemColumn::Sequence) {
		system.push(SystemColumn::Sequence);
	}
	Ok(system)
}

pub(crate) fn build_image_columns(
	system: &[SystemColumn],
	fields: &[ImageField],
	pre: &PreImage,
) -> Result<Vec<LayoutColumn>, ValueError> {
	let mut overlays = OverlaySlots::default();
	let system_columns = build_system_columns(system, &mut overlays)?;
	let mut columns = build_post_columns(fields, &mut overlays)?;
	match pre {
		PreImage::Omitted => (),
		PreImage::Same => push_same_columns(&mut columns),
		PreImage::Stored(_) => push_stored_columns(&mut columns, fields, &mut overlays)?,
		PreImage::Absent => push_absent_columns(&mut columns, fields, &mut overlays)?,
	}
	columns.extend(system_columns);
	Ok(columns)
}

fn build_system_columns(system: &[SystemColumn], overlays: &mut OverlaySlots) -> Result<Vec<LayoutColumn>, ValueError> {
	let mut columns = Vec::with_capacity(system.len());
	for column in system {
		columns.push(LayoutColumn {
			name: column.name().to_string(),
			field_type: FieldType::from(column.ty()),
			slot: overlays.take_for_system(*column)?,
		});
	}
	Ok(columns)
}

fn build_post_columns(fields: &[ImageField], overlays: &mut OverlaySlots) -> Result<Vec<LayoutColumn>, ValueError> {
	let mut columns = Vec::with_capacity(fields.len());
	for (index, field) in fields.iter().enumerate() {
		columns.push(LayoutColumn {
			name: field.name.clone(),
			field_type: field.field_type.clone(),
			slot: field.slot(0, index, overlays)?,
		});
	}
	Ok(columns)
}

fn push_same_columns(columns: &mut Vec<LayoutColumn>) {
	let same: Vec<LayoutColumn> = columns
		.iter()
		.map(|post| LayoutColumn {
			name: format!("pre_{}", post.name),
			field_type: post.field_type.clone(),
			slot: post.slot,
		})
		.collect();
	columns.extend(same);
}

fn push_stored_columns(
	columns: &mut Vec<LayoutColumn>,
	fields: &[ImageField],
	overlays: &mut OverlaySlots,
) -> Result<(), ValueError> {
	for (index, field) in fields.iter().enumerate() {
		columns.push(LayoutColumn {
			name: format!("pre_{}", field.name),
			field_type: field.field_type.clone(),
			slot: field.slot(1, index, overlays)?,
		});
	}
	Ok(())
}

fn push_absent_columns(
	columns: &mut Vec<LayoutColumn>,
	fields: &[ImageField],
	overlays: &mut OverlaySlots,
) -> Result<(), ValueError> {
	for field in fields {
		columns.push(LayoutColumn {
			name: format!("pre_{}", field.name),
			field_type: field.optional_type(),
			slot: overlays.take()?,
		});
	}
	Ok(())
}

pub(crate) fn header_slot(column: SystemColumn) -> Option<RowSlot> {
	let value = match column {
		SystemColumn::CreatedAt => RowHeader::CreatedAt,
		SystemColumn::UpdatedAt => RowHeader::UpdatedAt,
		SystemColumn::Time => RowHeader::Time,
		_ => return None,
	};
	Some(RowSlot::Header {
		base: 0,
		value,
	})
}

fn base_slot(base: u8, index: usize) -> Result<RowSlot, ValueError> {
	let index = u16::try_from(index)
		.map_err(|_| internal_error!("field {} is past what a row slot can name", index))?;
	Ok(RowSlot::Base {
		base,
		index,
	})
}
