// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::RowShape;
use reifydb_value::{
	error::ValueError,
	value::{
		container::{
			dictionary_array,
			digest_array::push_digest,
			temporal_array::{date_to_native, datetime_to_native, duration_to_native, time_to_native},
		},
		date::Date,
		datetime::DateTime,
		duration::Duration,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::ValueType,
	},
};

use crate::{
	error::CoreError,
	value::column::builder::{ColumnBuilder, TypedBuilder, array::append_fixed},
};

pub fn decode_cells<R: AsRef<[u8]>>(
	builder: &mut ColumnBuilder,
	name: &str,
	shape: &RowShape,
	index: usize,
	rows: &[R],
) -> Result<(), ValueError> {
	let value_type = shape.fields()[index].constraint.get_type();
	for row in rows {
		let row = row.as_ref();
		if !shape.is_defined(row, index) {
			builder.push_none();
			continue;
		}
		if !append_encoded(builder, value_type.inner_type(), shape, row, index) {
			return Err(CoreError::FrameError {
				message: format!(
					"type mismatch for column '{}'({}): incompatible with value {}",
					name,
					builder.get_type(),
					value_type
				),
			}
			.into());
		}
	}
	Ok(())
}

fn append_encoded(
	column: &mut ColumnBuilder,
	value_type: &ValueType,
	shape: &RowShape,
	bytes: &[u8],
	index: usize,
) -> bool {
	match (&mut column.inner, value_type) {
		(TypedBuilder::Bool(builder), ValueType::Bool) => {
			builder.append_value(shape.get::<bool>(bytes, index));
		}
		(TypedBuilder::Float32(builder), ValueType::Float32) => match shape.get::<f32>(bytes, index) {
			value if value.is_nan() => column.push_none(),
			value => builder.append_value(OrderedF32::canonical(value)),
		},
		(TypedBuilder::Float64(builder), ValueType::Float64) => match shape.get::<f64>(bytes, index) {
			value if value.is_nan() => column.push_none(),
			value => builder.append_value(OrderedF64::canonical(value)),
		},
		(TypedBuilder::Int8(builder), ValueType::Int8) => {
			builder.append_value(shape.get::<i8>(bytes, index));
		}
		(TypedBuilder::Int16(builder), ValueType::Int16) => {
			builder.append_value(shape.get::<i16>(bytes, index));
		}
		(TypedBuilder::Int32(builder), ValueType::Int32) => {
			builder.append_value(shape.get::<i32>(bytes, index));
		}
		(TypedBuilder::Int64(builder), ValueType::Int64) => {
			builder.append_value(shape.get::<i64>(bytes, index));
		}
		(TypedBuilder::Int128(builder), ValueType::Int128) => {
			builder.append_value(shape.get::<i128>(bytes, index));
		}
		(
			TypedBuilder::Utf8 {
				builder,
				..
			},
			ValueType::Utf8,
		) => {
			builder.append_value(shape.get_utf8(bytes, index));
		}
		(TypedBuilder::Uint8(builder), ValueType::Uint8) => {
			builder.append_value(shape.get::<u8>(bytes, index));
		}
		(TypedBuilder::Uint16(builder), ValueType::Uint16) => {
			builder.append_value(shape.get::<u16>(bytes, index));
		}
		(TypedBuilder::Uint32(builder), ValueType::Uint32) => {
			builder.append_value(shape.get::<u32>(bytes, index));
		}
		(TypedBuilder::Uint64(builder), ValueType::Uint64) => {
			builder.append_value(shape.get::<u64>(bytes, index));
		}
		(TypedBuilder::Uint128(builder), ValueType::Uint128) => {
			builder.append_value(shape.get::<u128>(bytes, index));
		}
		(TypedBuilder::Date(builder), ValueType::Date) => {
			builder.append_value(date_to_native(shape.get::<Date>(bytes, index)));
		}
		(TypedBuilder::DateTime(builder), ValueType::DateTime) => {
			builder.append_value(datetime_to_native(shape.get::<DateTime>(bytes, index)));
		}
		(TypedBuilder::Time(builder), ValueType::Time) => {
			builder.append_value(time_to_native(shape.get::<Time>(bytes, index)));
		}
		(TypedBuilder::Duration(builder), ValueType::Duration) => {
			builder.append_value(duration_to_native(shape.get::<Duration>(bytes, index)));
		}
		(TypedBuilder::Uuid4(builder), ValueType::Uuid4) => {
			append_fixed(builder, shape.get::<Uuid4>(bytes, index).as_bytes());
		}
		(TypedBuilder::Uuid7(builder), ValueType::Uuid7) => {
			append_fixed(builder, shape.get::<Uuid7>(bytes, index).as_bytes());
		}
		(TypedBuilder::IdentityId(builder), ValueType::IdentityId) => {
			append_fixed(builder, shape.get::<IdentityId>(bytes, index).as_bytes());
		}
		(
			TypedBuilder::Blob {
				builder,
				..
			},
			ValueType::Blob,
		) => {
			builder.append_value(shape.get_blob_slice(bytes, index));
		}
		(
			TypedBuilder::Decimal(builder),
			ValueType::Decimal {
				..
			},
		) => {
			builder.push(&shape.get_decimal(bytes, index));
		}
		(
			TypedBuilder::DictionaryId {
				builder,
				..
			},
			ValueType::DictionaryId,
		) => {
			append_fixed(builder, &dictionary_array::encode(shape.get_dictionary_id(bytes, index)));
		}
		(
			TypedBuilder::Digest {
				builder,
				inner,
				accuracy,
			},
			ValueType::Digest {
				inner: field_inner,
				accuracy: field_accuracy,
			},
		) if *inner == **field_inner && *accuracy == *field_accuracy => {
			push_digest(builder, &shape.get_digest(bytes, index));
		}
		(
			TypedBuilder::Any {
				..
			},
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_),
		) => column.push_value(shape.get_value(bytes, index)),
		_ => return false,
	}
	true
}
