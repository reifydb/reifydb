// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	row::{
		bytes::EncodedBytes,
		shape::{RowFamily, RowShape, RowShapeField},
		view::{Row, RowBase},
	},
	writer::Writer,
};
use reifydb_value::{util::cowvec::CowVec, value::row_number::RowNumber};

use crate::flow::port::codec::{PortDecode, PortEncode, read_count, read_items, unknown_tag, write_count};

const ROW_BYTES_MIN: usize = 8;
const BASE_BYTES_MIN: usize = 16;
const SHAPE_BYTES_MIN: usize = 5;
const BASES_LIMIT: usize = 256;
const OVERLAY_LIMIT: usize = 65536;

pub(crate) struct WrittenShapes<'rows>(Vec<&'rows RowShape>);

impl<'rows> WrittenShapes<'rows> {
	pub(crate) fn of(rows: impl Iterator<Item = &'rows Row>) -> Self {
		let mut shapes = Self(Vec::new());
		for base in rows.flat_map(Row::bases) {
			if shapes.position(base.shape()).is_none() {
				shapes.0.push(base.shape());
			}
		}
		shapes
	}

	fn position(&self, shape: &RowShape) -> Option<usize> {
		self.0.iter().position(|written| *written == shape)
	}

	pub(crate) fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		write_count(self.0.len(), writer)?;
		for shape in &self.0 {
			writer.u8(shape.family() as u8);
			shape.fields().encode(writer)?;
		}
		Ok(())
	}
}

impl PortEncode for RowShapeField {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.name.encode(writer)?;
		self.constraint.encode(writer)?;
		self.offset.encode(writer)?;
		self.size.encode(writer)
	}
}

impl PortDecode<'_> for RowShapeField {
	const BYTES_MIN: usize = 14;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(RowShapeField {
			name: PortDecode::decode(reader)?,
			constraint: PortDecode::decode(reader)?,
			offset: PortDecode::decode(reader)?,
			size: PortDecode::decode(reader)?,
		})
	}
}

pub(crate) struct ShapeTable(Vec<RowShape>);

impl ShapeTable {
	pub(crate) fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let count = read_count(reader, SHAPE_BYTES_MIN)?;
		let mut shapes = Vec::with_capacity(count);
		for _ in 0..count {
			shapes.push(decode_shape(reader)?);
		}
		Ok(Self(shapes))
	}
}

fn decode_shape(reader: &mut Reader<'_>) -> Result<RowShape, DecodeError> {
	let offset = reader.offset();
	let tag = reader.u8()?;
	let family = RowFamily::from_u8(tag).ok_or_else(|| unknown_tag("row family", tag, offset))?;
	let fields: Vec<RowShapeField> = read_items(reader)?;
	RowShape::from_untrusted_layout(family, fields)
}

pub(crate) fn encode_rows(
	rows: &[Row],
	shapes: &WrittenShapes<'_>,
	writer: &mut Writer<'_>,
) -> Result<(), EncodeError> {
	write_count(rows.len(), writer)?;
	for row in rows {
		write_count(row.bases().len(), writer)?;
		for (position, base) in (0..=u8::MAX).zip(row.bases()) {
			let Some(shape) = shapes.position(base.shape()) else {
				return Err(EncodeError::Serialization(
					"row shape is not in the shape table".to_string(),
				));
			};
			write_count(shape, writer)?;
			row.row_number(position).encode(writer)?;
			base.bytes().as_slice().encode(writer)?;
		}
		row.overlay().encode(writer)?;
	}
	Ok(())
}

pub(crate) fn decode_rows(shapes: &ShapeTable, reader: &mut Reader<'_>) -> Result<Arc<[Row]>, DecodeError> {
	let count = read_count(reader, ROW_BYTES_MIN)?;
	let mut rows = Vec::with_capacity(count);
	for _ in 0..count {
		rows.push(decode_row(shapes, reader)?);
	}
	Ok(rows.into())
}

fn decode_row(shapes: &ShapeTable, reader: &mut Reader<'_>) -> Result<Row, DecodeError> {
	let count = read_count(reader, BASE_BYTES_MIN)?;
	if count > BASES_LIMIT {
		return Err(DecodeError::InvalidData(format!("row has {count} bases, at most {BASES_LIMIT} fit")));
	}
	let mut bases = Vec::with_capacity(count);
	for _ in 0..count {
		bases.push(decode_base(shapes, reader)?);
	}
	let overlay = Vec::decode(reader)?;
	if overlay.len() > OVERLAY_LIMIT {
		return Err(DecodeError::InvalidData(format!(
			"row has {} overlay values, at most {OVERLAY_LIMIT} fit",
			overlay.len()
		)));
	}
	Ok(Row::new(bases.into(), overlay.into()))
}

fn decode_base(shapes: &ShapeTable, reader: &mut Reader<'_>) -> Result<RowBase, DecodeError> {
	let position = reader.u32()?;
	let shape = usize::try_from(position).ok().and_then(|position| shapes.0.get(position)).ok_or_else(|| {
		DecodeError::InvalidData(format!("row names shape {position} of {} shapes", shapes.0.len()))
	})?;
	let row_number = RowNumber::decode(reader)?;
	let bytes = <&[u8]>::decode(reader)?;
	shape.check_untrusted_row(bytes)?;
	Ok(RowBase::new(EncodedBytes(CowVec::new(bytes.to_vec())), shape.clone(), row_number))
}
