// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	constraint::decode_type_constraint_info,
	reader::Reader,
	row::{
		pod::EncodedPodRow,
		shape::{
			RowFamily, RowShape, RowShapeField,
			fingerprint::{RowShapeFingerprint, compute_fingerprint},
			id::RowShapeId,
			registered::RegisteredRowShape,
		},
	},
};
use reifydb_core::{
	error::diagnostic::internal::internal,
	key::{
		any::TaggedKey,
		row::meta::{RowShapeFieldKey, RowShapeFingerprintKey, RowShapeKey},
	},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use tracing::{Span, field, instrument};

use super::shape::{shape_field, shape_header, shape_index};

#[instrument(
	name = "shape_store::find_id",
	level = "trace",
	skip(txn),
	fields(fingerprint = ?fingerprint, found = field::Empty)
)]
pub(crate) fn find_row_shape_id_by_fingerprint(
	txn: &mut Transaction<'_>,
	fingerprint: RowShapeFingerprint,
) -> Result<Option<RowShapeId>, ValueError> {
	let key = RowShapeFingerprintKey::new(fingerprint);
	let Some(entry) = txn.get(&[key.into()])?.pop().flatten() else {
		Span::current().record("found", false);
		return Ok(None);
	};
	Span::current().record("found", true);
	shape_index::decode(EncodedPodRow::view(&entry.bytes)).map(Some)
}

#[instrument(
	name = "shape_store::find",
	level = "trace",
	skip(txn),
	fields(id = %id, found = field::Empty, field_count = field::Empty)
)]
pub(crate) fn find_row_shape_by_id(txn: &mut Transaction<'_>, id: RowShapeId) -> Result<Option<RowShape>, ValueError> {
	let Some(header_entry) = txn.get(&[RowShapeKey::new(id).into()])?.pop().flatten() else {
		Span::current().record("found", false);
		Span::current().record("field_count", 0);
		return Ok(None);
	};
	let (family, field_count) = shape_header::decode(EncodedPodRow::view(&header_entry.bytes))?;
	let shape = read_shape(txn, id, family, field_count as usize)?;
	Span::current().record("found", true);
	Span::current().record("field_count", shape.field_count());
	Ok(Some(shape))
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
pub fn load_all_row_shapes(rx: &mut Transaction<'_>) -> Result<Vec<RegisteredRowShape>, ValueError> {
	let mut shape_headers: Vec<(RowShapeId, RowFamily, usize)> = Vec::new();

	{
		let range = RowShapeKey::full_scan();
		let stream = rx.range(range, RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;

			let TaggedKey::RowShape(shape_key) = &entry.key else {
				return Err(ValueError(Box::new(internal("Failed to decode shape key"))));
			};

			let (family, field_count) = shape_header::decode(EncodedPodRow::view(&entry.bytes))?;

			shape_headers.push((shape_key.id, family, field_count as usize));
		}
	}

	let mut shapes = Vec::with_capacity(shape_headers.len());
	for (id, family, field_count) in shape_headers {
		shapes.push(RegisteredRowShape::new(read_shape(rx, id, family, field_count)?, id));
	}

	let total_fields: usize = shapes.iter().map(|s| s.field_count()).sum();
	Span::current().record("shape_count", shapes.len());
	Span::current().record("total_fields", total_fields);

	Ok(shapes)
}

fn read_shape(
	txn: &mut Transaction<'_>,
	id: RowShapeId,
	family: RowFamily,
	field_count: usize,
) -> Result<RowShape, ValueError> {
	let mut fields = Vec::with_capacity(field_count);
	for i in 0..field_count {
		let field_key = RowShapeFieldKey::new(id, i as u16);
		let field_entry = txn.get(&[field_key.into()])?.pop().flatten().ok_or_else(|| {
			ValueError(Box::new(internal(format!("RowShape field {} missing for shape id {}", i, id))))
		})?;

		let name = shape_field::SHAPE.get_utf8(&field_entry.bytes, shape_field::NAME).to_string();
		let constraint = decode_type_constraint_info(&mut Reader::new(
			shape_field::SHAPE.get_blob_slice(&field_entry.bytes, shape_field::TYPE_CONSTRAINT),
		))
		.unwrap_or_else(|error| panic!("invalid persisted type of row shape field {name}: {error}"));
		let offset = shape_field::SHAPE.get::<u32>(&field_entry.bytes, shape_field::OFFSET);
		let size = shape_field::SHAPE.get::<u32>(&field_entry.bytes, shape_field::SIZE);

		fields.push(RowShapeField {
			name,
			constraint,
			offset,
			size,
		});
	}
	let fingerprint = compute_fingerprint(family, &fields);
	Ok(RowShape::from_parts(family, fingerprint, fields))
}

#[cfg(test)]
mod tests;
