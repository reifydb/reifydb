// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	constraint::decode_type_constraint_info,
	reader::Reader,
	row::{
		pod::EncodedPodRow,
		shape::{RowFamily, RowShape, RowShapeField, fingerprint::RowShapeFingerprint},
	},
};
use reifydb_core::{
	error::diagnostic::internal::internal,
	key::{
		any::TaggedKey,
		row::meta::{RowShapeFieldKey, RowShapeKey},
	},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use tracing::{Span, field, instrument};

use super::shape::{shape_field, shape_header};

#[instrument(
	name = "shape_store::find",
	level = "trace",
	skip(txn),
	fields(
		fingerprint = ?fingerprint,
		found = field::Empty,
		field_count = field::Empty
	)
)]
pub(crate) fn find_row_shape_by_fingerprint(
	txn: &mut Transaction<'_>,
	fingerprint: RowShapeFingerprint,
) -> Result<Option<RowShape>, ValueError> {
	let header_key = RowShapeKey::new(fingerprint);
	let header_entry = match txn.get(&[header_key.clone().into()])?.pop().flatten() {
		Some(entry) => entry,
		None => {
			Span::current().record("found", false);
			Span::current().record("field_count", 0);
			return Ok(None);
		}
	};

	let (family, field_count) = shape_header::decode(EncodedPodRow::view(&header_entry.bytes))?;
	let field_count = field_count as usize;

	let mut fields = Vec::with_capacity(field_count);
	for i in 0..field_count {
		let field_key = RowShapeFieldKey::new(fingerprint, i as u16);
		let field_entry = txn.get(&[field_key.clone().into()])?.pop().flatten().ok_or_else(|| {
			ValueError(Box::new(internal(format!(
				"RowShape field {} missing for fingerprint {:?}",
				i, fingerprint
			))))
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

	Span::current().record("found", true);
	Span::current().record("field_count", field_count);
	Ok(Some(RowShape::from_parts(family, fingerprint, fields)))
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
pub fn load_all_row_shapes(rx: &mut Transaction<'_>) -> Result<Vec<RowShape>, ValueError> {
	let mut shape_headers: Vec<(RowShapeFingerprint, RowFamily, usize)> = Vec::new();

	{
		let range = RowShapeKey::full_scan();
		let stream = rx.range(range, RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;

			let TaggedKey::RowShape(shape_key) = &entry.key else {
				return Err(ValueError(Box::new(internal("Failed to decode shape key"))));
			};

			let (family, field_count) = shape_header::decode(EncodedPodRow::view(&entry.bytes))?;

			shape_headers.push((shape_key.fingerprint, family, field_count as usize));
		}
	}

	let mut shapes = Vec::with_capacity(shape_headers.len());

	for (fingerprint, family, field_count) in shape_headers {
		let mut fields = Vec::with_capacity(field_count);

		for i in 0..field_count {
			let field_key = RowShapeFieldKey::new(fingerprint, i as u16);
			let field_entry = rx.get(&[field_key.clone().into()])?.pop().flatten().ok_or_else(|| {
				ValueError(Box::new(internal(format!(
					"RowShape field {} missing for fingerprint {:?}",
					i, fingerprint
				))))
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

		shapes.push(RowShape::from_parts(family, fingerprint, fields));
	}

	let total_fields: usize = shapes.iter().map(|s| s.field_count()).sum();
	Span::current().record("shape_count", shapes.len());
	Span::current().record("total_fields", total_fields);

	Ok(shapes)
}

#[cfg(test)]
mod tests;
