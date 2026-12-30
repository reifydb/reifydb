// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{
	layout::{LayoutColumn, names::NameLookup},
	shape::RowShape,
	view::{RowHeader, RowOverlayIndex, RowSlot},
};
use reifydb_model::{
	interface::catalog::{column::Column, dictionary::Dictionary},
	internal_err, internal_error,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::Constraint, sumtype::SumTypeId, system_columns::SystemColumn, value_type::field::FieldType,
	},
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
	let names = NameLookup::new(columns.iter().map(|column| column.name.as_str()));
	for field in shape.fields().iter().take(columns.len()) {
		let column = names.first(&field.name).map(|index| &columns[index]);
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
				sumtype: column.and_then(declared_sumtype),
				..FieldType::from(constraint.get_type())
			},
			dictionary,
		});
	}
	Ok(fields)
}

fn declared_sumtype(column: &Column) -> Option<SumTypeId> {
	match column.constraint.constraint() {
		Some(Constraint::SumType(id)) => Some(*id),
		_ => None,
	}
}

pub(crate) fn system_columns(posts: &[Image]) -> Result<Vec<SystemColumn>, ValueError> {
	let Some(first) = posts.first() else {
		return Ok(Vec::new());
	};
	let carried = first.shape.family().system_columns();
	let mut system = vec![SystemColumn::RowNumbers];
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
) -> Result<(Vec<LayoutColumn>, Option<Vec<LayoutColumn>>), ValueError> {
	let mut overlays = OverlaySlots::default();
	let system_columns = build_system_columns(system, &mut overlays)?;
	let mut columns = build_post_columns(fields, &mut overlays)?;
	let mut pre_columns = match pre {
		PreImage::Omitted | PreImage::Absent => None,
		PreImage::Same => Some(columns.clone()),
		PreImage::Stored(_) => Some(build_stored_columns(fields, &mut overlays)?),
	};
	if let Some(pre_columns) = &mut pre_columns {
		pre_columns.extend(system_columns
			.iter()
			.filter(|column| SystemColumn::from_name(&column.name) == Some(SystemColumn::RowNumbers))
			.cloned());
	}
	columns.extend(system_columns);
	Ok((columns, pre_columns))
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

fn build_stored_columns(fields: &[ImageField], overlays: &mut OverlaySlots) -> Result<Vec<LayoutColumn>, ValueError> {
	let mut columns = Vec::with_capacity(fields.len());
	for (index, field) in fields.iter().enumerate() {
		columns.push(LayoutColumn {
			name: field.name.clone(),
			field_type: field.field_type.clone(),
			slot: field.slot(1, index, overlays)?,
		});
	}
	Ok(columns)
}

pub(crate) fn header_slot(column: SystemColumn) -> Option<RowSlot> {
	let value = match column {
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
