// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::discriminant;

use postcard::{from_bytes, to_allocvec};
use reifydb_value::value::{Value, value_type::ValueType};
use smallvec::{SmallVec, smallvec};

use crate::{
	error::{DecodeError, EncodeError},
	row::{
		bytes::{EncodedRowBuilder, internal::Internal},
		shape::{Inner, RowShape},
		view::{OVERLAY_INLINE_CAP, Row, RowOverlayIndex, RowSlot},
	},
};

pub fn encode_rows(shape: &RowShape, rows: &[Row]) -> Result<Vec<u8>, EncodeError> {
	let encoded = rows.iter().map(|row| encode_row(shape, row)).collect::<Result<Vec<Vec<u8>>, EncodeError>>()?;
	let inner: &Inner = shape;
	to_allocvec(&(inner, encoded)).map_err(|error| EncodeError::Serialization(error.to_string()))
}

pub fn decode_rows(bytes: &[u8]) -> Result<(RowShape, Vec<Row>), DecodeError> {
	let (inner, encoded): (Inner, Vec<Vec<u8>>) =
		from_bytes(bytes).map_err(|error| DecodeError::Deserialization(error.to_string()))?;
	let shape = RowShape::from_parts(inner.family, inner.fingerprint, inner.fields);
	let rows = encoded.iter().map(|row| decode_row(&shape, row)).collect::<Result<Vec<Row>, DecodeError>>()?;
	Ok((shape, rows))
}

pub fn encode_shape(shape: &RowShape) -> Result<Vec<u8>, EncodeError> {
	let inner: &Inner = shape;
	to_allocvec(inner).map_err(|error| EncodeError::Serialization(error.to_string()))
}

pub fn encode_values_row(shape: &RowShape, values: &[Value]) -> Result<Vec<u8>, EncodeError> {
	let mut builder = EncodedRowBuilder::zeroed(shape.total_static_size());
	for (index, (field, value)) in shape.fields().iter().zip(values).enumerate() {
		let field_type = field.constraint.get_type().inner_type().clone();
		match value {
			Value::None {
				..
			} => shape.set_none(&mut builder, index),
			value if discriminant(&value.get_type()) == discriminant(&field_type) => {
				shape.set_value(&mut builder, index, value)
			}
			value => {
				return Err(EncodeError::UnsupportedType(format!(
					"field '{}' is {:?}, value is {:?}",
					field.name,
					field_type,
					value.get_type()
				)));
			}
		}
	}
	Ok(builder.take_buffer())
}

fn encode_row(shape: &RowShape, row: &Row) -> Result<Vec<u8>, EncodeError> {
	let mut builder = EncodedRowBuilder::zeroed(shape.total_static_size());
	for (index, field) in shape.fields().iter().enumerate() {
		let slot = RowSlot::Overlay(RowOverlayIndex::try_from(index)?);
		match field.constraint.get_type().inner_type() {
			ValueType::Utf8 => match row.utf8(slot) {
				Some(text) => shape.set_utf8(&mut builder, index, text),
				None => shape.set_none(&mut builder, index),
			},
			_ => shape.set_value(&mut builder, index, &row.value(slot)),
		}
	}
	Ok(builder.take_buffer())
}

fn decode_row(shape: &RowShape, bytes: &[u8]) -> Result<Row, DecodeError> {
	let expected = shape.total_static_size();
	if bytes.len() < expected {
		return Err(DecodeError::UnexpectedEof {
			expected,
			available: bytes.len(),
		});
	}
	let overlay: SmallVec<[Value; OVERLAY_INLINE_CAP]> = shape
		.fields()
		.iter()
		.enumerate()
		.map(|(index, field)| match shape.is_defined(bytes, index) {
			true => shape.get_value(bytes, index),
			false => Value::none_of(field.constraint.get_type().inner_type().clone()),
		})
		.collect();
	Ok(Row::new(smallvec![], overlay))
}
