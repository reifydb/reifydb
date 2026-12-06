// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_select::concat::concat as concat_arrays;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowShape, RowShapeField},
};
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::ColumnView,
		constraint::Constraint,
		container::{
			dictionary_array,
			digest_array::push_digest,
			temporal_array::{
				date_to_native, datetime_array, datetime_to_native, duration_to_native, time_to_native,
			},
		},
		date::Date,
		datetime::DateTime,
		duration::Duration,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		row_number::RowNumber,
		system_columns::{SystemColumn, is_system_field, stamp_system_columns, system_column, system_field},
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::ValueType,
	},
};

use crate::{
	error::CoreError,
	internal_err,
	value::{
		batch::{assemble, frame_error},
		column::builder::{ColumnBuilder, TypedBuilder, array::append_fixed},
	},
};
pub fn from_encoded_bytes(
	shape: &RowShape,
	ids: &[RowNumber],
	rows: &[EncodedBytes],
) -> Result<RecordBatch, ValueError> {
	from_encoded(shape, ids, rows)
}

pub fn from_encoded_slices(shape: &RowShape, ids: &[RowNumber], rows: &[&[u8]]) -> Result<RecordBatch, ValueError> {
	from_encoded(shape, ids, rows)
}

fn from_encoded<R: AsRef<[u8]>>(shape: &RowShape, ids: &[RowNumber], rows: &[R]) -> Result<RecordBatch, ValueError> {
	assert_eq!(ids.len(), rows.len(), "ids length must match rows length");

	let mut columns = Vec::with_capacity(shape.field_count());
	for (index, field) in shape.fields().iter().enumerate() {
		let mut builder = ColumnBuilder::with_capacity(field.constraint.get_type(), rows.len());
		if let Some(Constraint::Dictionary(dict_id, _)) = field.constraint.constraint() {
			builder.set_dictionary_id(*dict_id);
		}
		decode_cells(&mut builder, &field.name, shape, index, rows)?;
		columns.push(builder.finish(&field.name));
	}

	for (column, array) in stamps(shape, rows, ids)? {
		columns.push((system_field(column, array.logical_null_count() > 0), array));
	}
	assemble(columns, HashMap::new(), rows.len())
}

pub fn append_rows(
	batch: RecordBatch,
	shape: &RowShape,
	rows: impl IntoIterator<Item = impl Into<EncodedBytes>>,
	row_numbers: Vec<RowNumber>,
) -> Result<RecordBatch, ValueError> {
	append_shaped_rows(batch, shape, rows, row_numbers, false)
}

pub fn append_rows_fitted(
	batch: RecordBatch,
	shape: &RowShape,
	rows: impl IntoIterator<Item = impl Into<EncodedBytes>>,
	row_numbers: Vec<RowNumber>,
) -> Result<RecordBatch, ValueError> {
	append_shaped_rows(batch, shape, rows, row_numbers, true)
}

fn append_shaped_rows(
	batch: RecordBatch,
	shape: &RowShape,
	rows: impl IntoIterator<Item = impl Into<EncodedBytes>>,
	row_numbers: Vec<RowNumber>,
	fit: bool,
) -> Result<RecordBatch, ValueError> {
	let schema = batch.schema();
	let user: Vec<usize> = schema
		.fields()
		.iter()
		.enumerate()
		.filter(|(_, field)| !is_system_field(field))
		.map(|(index, _)| index)
		.collect();
	if user.len() < shape.field_count() || (!fit && user.len() != shape.field_count()) {
		return Err(CoreError::FrameError {
			message: format!(
				"mismatched column count: expected {}, got {}",
				user.len(),
				shape.field_count()
			),
		}
		.into());
	}

	let rows: Vec<EncodedBytes> = rows.into_iter().map(Into::into).collect();
	if !row_numbers.is_empty() && row_numbers.len() != rows.len() {
		return Err(CoreError::FrameError {
			message: format!(
				"row_numbers length {} does not match rows length {}",
				row_numbers.len(),
				rows.len()
			),
		}
		.into());
	}

	let names: Vec<&str> = user.iter().map(|&index| schema.field(index).name().as_str()).collect();
	let mut builders = Vec::with_capacity(user.len());
	for (&index, field) in user.iter().zip(shape.fields()) {
		let view = ColumnView::try_from((batch.column(index), schema.field(index)))?;
		builders.push(retyped(&view, field, rows.len()));
	}

	for (index, (builder, name)) in builders.iter_mut().zip(&names).enumerate() {
		decode_cells(builder, name, shape, index, &rows)?;
	}

	for &index in &user[shape.field_count()..] {
		let view = ColumnView::try_from((batch.column(index), schema.field(index)))?;
		let mut builder = ColumnBuilder::from_view(&view);
		for _ in 0..rows.len() {
			builder.push_none();
		}
		builders.push(builder);
	}

	let columns = names.iter().zip(builders).map(|(name, builder)| builder.finish(name)).collect();
	let out = assemble(columns, schema.metadata().clone(), batch.num_rows() + rows.len())?;
	merge_system_columns(out, &batch, stamps(shape, &rows, &row_numbers)?, rows.len())
}

fn stamps<R: AsRef<[u8]>>(
	shape: &RowShape,
	rows: &[R],
	row_numbers: &[RowNumber],
) -> Result<Vec<(SystemColumn, ArrayRef)>, ValueError> {
	let mut columns: Vec<(SystemColumn, ArrayRef)> = Vec::new();
	if !row_numbers.is_empty() {
		let values = UInt64Array::from_iter_values(row_numbers.iter().map(|row_number| row_number.0));
		columns.push((SystemColumn::RowNumbers, Arc::new(values)));
	}
	if rows.is_empty() {
		return Ok(columns);
	}
	let carried = shape.family().system_columns();
	if carried.contains(&SystemColumn::CreatedAt) {
		columns.push((
			SystemColumn::CreatedAt,
			Arc::new(datetime_array(rows.iter().map(|row| shape.created_at(row.as_ref())))),
		));
	}
	if carried.contains(&SystemColumn::UpdatedAt) {
		columns.push((
			SystemColumn::UpdatedAt,
			Arc::new(datetime_array(rows.iter().map(|row| shape.updated_at(row.as_ref())))),
		));
	}
	let time: Vec<DateTime> = rows.iter().filter_map(|row| shape.time(row.as_ref())).collect();
	match time.len() {
		0 => {}
		stamped if stamped == rows.len() => columns.push((SystemColumn::Time, Arc::new(datetime_array(time)))),
		stamped => {
			return internal_err!(
				"{} of {} rows carry a {} stamp",
				stamped,
				rows.len(),
				SystemColumn::Time
			);
		}
	}
	if carried.contains(&SystemColumn::Sequence) {
		columns.push((
			SystemColumn::Sequence,
			Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| shape.sequence(row.as_ref())))),
		));
	}
	Ok(columns)
}

fn merge_system_columns(
	out: RecordBatch,
	batch: &RecordBatch,
	fresh: Vec<(SystemColumn, ArrayRef)>,
	appended: usize,
) -> Result<RecordBatch, ValueError> {
	if let Some(field) = batch
		.schema_ref()
		.fields()
		.iter()
		.find(|field| is_system_field(field) && SystemColumn::from_name(field.name()).is_none())
	{
		return internal_err!("unknown system column {}", field.name());
	}
	let mut merged_columns: Vec<(SystemColumn, ArrayRef)> = Vec::new();
	for column in SystemColumn::ALL {
		let new = fresh.iter().find(|(fresh_column, _)| *fresh_column == column).map(|(_, array)| array);
		let merged = match (system_column(batch, column), new) {
			(Some(old), Some(new)) => concat_arrays(&[old.as_ref(), new.as_ref()]).map_err(frame_error)?,
			(Some(old), None) if appended == 0 => old.clone(),
			(Some(_), None) if batch.num_rows() == 0 => continue,
			(None, Some(new)) if batch.num_rows() == 0 => new.clone(),
			(None, None) => continue,
			_ => {
				return Err(CoreError::AppendSystemColumnMismatch {
					column: column.to_string(),
				}
				.into());
			}
		};
		merged_columns.push((column, merged));
	}
	stamp_system_columns(out, merged_columns)
}

fn retyped(view: &ColumnView, field: &RowShapeField, appended: usize) -> ColumnBuilder {
	let target = field.constraint.get_type();
	let mut builder = match view.is_untyped_none() && !matches!(target, ValueType::Option(_)) {
		true => {
			let mut builder = ColumnBuilder::with_capacity(target, view.len() + appended);
			for _ in 0..view.len() {
				builder.push_none();
			}
			builder
		}
		false => ColumnBuilder::from_view(view),
	};
	if builder.dictionary_id().is_none()
		&& let Some(Constraint::Dictionary(dict_id, _)) = field.constraint.constraint()
	{
		builder.set_dictionary_id(*dict_id);
	}
	builder
}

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
