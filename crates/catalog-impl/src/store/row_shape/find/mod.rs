// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	constraint::decode_type_constraint_info,
	reader::Reader,
	row::{
		bytes::EncodedBytes,
		pod::EncodedPodRow,
		shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
	},
};
use reifydb_model::{
	error::diagnostic::internal::internal,
	interface::catalog::{row_shape::OwnedRowShape, storage::StorageId},
	key::{
		any::TaggedKey,
		row::meta::{RowShapeFieldKey, RowShapeKey},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use tracing::{Span, field, instrument};

use super::shape::{shape_field, shape_header};

#[instrument(
	name = "shape_store::find",
	level = "trace",
	skip(txn),
	fields(id = %id, found = field::Empty, field_count = field::Empty)
)]
pub(crate) fn find_row_shape_by_id(
	txn: &mut Transaction<'_>,
	id: RowShapeId,
) -> Result<Option<OwnedRowShape>, ValueError> {
	let Some(header_entry) = txn.get(&[RowShapeKey::new(id).into()])?.pop().flatten() else {
		Span::current().record("found", false);
		Span::current().record("field_count", 0);
		return Ok(None);
	};
	let (owner, family, field_count, columns) = shape_header::decode(EncodedPodRow::view(&header_entry.bytes))?;
	let fields = read_fields(txn, id, field_count as usize)?;
	let shape = build_shape(family, fields, columns);
	Span::current().record("found", true);
	Span::current().record("field_count", shape.field_count());
	Ok(Some(OwnedRowShape::new(owner, RegisteredRowShape::new(shape, id))))
}

#[instrument(
	name = "shape_store::load_all",
	level = "debug",
	skip(rx),
	fields(
		shape_count = field::Empty,
		total_fields = field::Empty
	)
)]
pub fn load_all_row_shapes(rx: &mut Transaction<'_>) -> Result<Vec<OwnedRowShape>, ValueError> {
	let mut shape_headers: Vec<(RowShapeId, StorageId, RowFamily, usize, Vec<u64>)> = Vec::new();

	{
		let range = RowShapeKey::full_scan();
		let stream = rx.range(range, RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;

			let TaggedKey::RowShape(shape_key) = &entry.key else {
				return Err(ValueError(Box::new(internal("Failed to decode shape key"))));
			};

			let (owner, family, field_count, columns) =
				shape_header::decode(EncodedPodRow::view(&entry.bytes))?;

			shape_headers.push((shape_key.id, owner, family, field_count as usize, columns));
		}
	}

	let mut shapes = Vec::with_capacity(shape_headers.len());
	for (id, owner, family, field_count, columns) in shape_headers {
		let fields = load_fields(rx, id, field_count)?;
		let shape = RegisteredRowShape::new(build_shape(family, fields, columns), id);
		shapes.push(OwnedRowShape::new(owner, shape));
	}

	let total_fields: usize = shapes.iter().map(|s| s.field_count()).sum();
	Span::current().record("shape_count", shapes.len());
	Span::current().record("total_fields", total_fields);

	Ok(shapes)
}

fn read_fields(txn: &mut Transaction<'_>, id: RowShapeId, count: usize) -> Result<Vec<RowShapeField>, ValueError> {
	(0..count)
		.map(|index| {
			let key = RowShapeFieldKey::new(id, index as u16);
			let entry = txn.get(&[key.into()])?.pop().flatten().ok_or_else(|| missing_field(id, index))?;
			Ok(read_field(&entry.bytes))
		})
		.collect()
}

fn load_fields(txn: &mut Transaction<'_>, id: RowShapeId, count: usize) -> Result<Vec<RowShapeField>, ValueError> {
	let mut stored = vec![None; count];
	for entry in txn.range(RowShapeFieldKey::full_scan(id), RangeScope::All, 1024)? {
		let entry = entry?;
		let TaggedKey::RowShapeField(key) = &entry.key else {
			return Err(ValueError(Box::new(internal("Failed to decode shape field key"))));
		};
		if let Some(field) = stored.get_mut(key.field_index as usize) {
			*field = Some(read_field(&entry.bytes));
		}
	}
	stored.into_iter().enumerate().map(|(index, field)| field.ok_or_else(|| missing_field(id, index))).collect()
}

fn missing_field(id: RowShapeId, index: usize) -> ValueError {
	ValueError(Box::new(internal(format!("RowShape field {index} missing for shape id {id}"))))
}

fn build_shape(family: RowFamily, fields: Vec<RowShapeField>, columns: Vec<u64>) -> RowShape {
	let shape = RowShape::from_layout(family, fields);
	match columns.is_empty() {
		true => shape,
		false => shape.with_columns(columns),
	}
}

fn read_field(bytes: &EncodedBytes) -> RowShapeField {
	let name = shape_field::SHAPE.get_utf8(bytes, shape_field::NAME).to_string();
	let constraint = decode_type_constraint_info(&mut Reader::new(
		shape_field::SHAPE.get_blob_slice(bytes, shape_field::TYPE_CONSTRAINT),
	))
	.unwrap_or_else(|error| panic!("invalid persisted type of row shape field {name}: {error}"));
	RowShapeField {
		name,
		constraint,
		offset: shape_field::SHAPE.get::<u32>(bytes, shape_field::OFFSET),
		size: shape_field::SHAPE.get::<u32>(bytes, shape_field::SIZE),
	}
}

#[cfg(test)]
mod tests;
