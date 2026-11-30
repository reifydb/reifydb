// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem, sync::Arc};

use arrow_array::{
	Array, ArrayRef, ArrowPrimitiveType, GenericByteArray, PrimitiveArray, RecordBatch, RecordBatchOptions,
	UInt64Array, new_null_array, types::ByteArrayType,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{ArrowError, FieldRef, Schema, SchemaRef};
use arrow_select::{
	concat::{concat as concat_arrays, concat_batches},
	take::take,
};
use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowShape, RowShapeField},
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	util::kernel,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		constraint::Constraint,
		container::{
			decimal_array::DecimalView,
			dictionary_array,
			digest_array::{self, push_digest},
			temporal_array::{
				date_to_native, datetime_array, datetime_to_native, duration_to_native, time_to_native,
			},
		},
		date::Date,
		datetime::DateTime,
		digest::Digest,
		duration::Duration,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		row_number::RowNumber,
		sumtype::SumTypeId,
		system_columns::{
			SystemColumn, column_view, is_system_field, stamp_system_columns, sumtype_tag_index,
			system_column, system_field,
		},
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{
			ValueType,
			field::{from_field, to_field},
		},
	},
};

use crate::{
	error::CoreError,
	interface::catalog::column::Column as CatalogColumn,
	internal_err, internal_error,
	metrics::heap::HeapSize,
	value::column::{
		builder::{ColumnBuilder, TypedBuilder, append_fixed},
		factory::from_one,
		nulls::none_filler,
		view::group_by::{GroupKeyDict, GroupRows, group_rows},
	},
};

pub fn batch(columns: Vec<(FieldRef, ArrayRef)>) -> Result<RecordBatch, ValueError> {
	let row_count = columns.first().map_or(0, |(_, array)| array.len());
	assemble(columns, HashMap::new(), row_count)
}

pub fn mark_tag_columns(batch: RecordBatch, sumtypes: &HashMap<String, SumTypeId>) -> Result<RecordBatch, ValueError> {
	if sumtypes.is_empty() {
		return Ok(batch);
	}
	let schema = batch.schema();
	let mut columns = Vec::with_capacity(batch.num_columns());
	for (field, array) in schema.fields().iter().zip(batch.columns()) {
		let field = match sumtypes.get(field.name()) {
			Some(id) => mark_field(field, *id)?,
			None => field.clone(),
		};
		columns.push((field, array.clone()));
	}
	batch_with(&schema, columns, batch.num_rows())
}

pub fn mark_field(field: &FieldRef, id: SumTypeId) -> Result<FieldRef, ValueError> {
	let mut field_type = from_field(field)?;
	if field_type.value_type.as_ref().map(ValueType::inner_type) != Some(&ValueType::Uint1) {
		return Err(internal_error!("sumtype tag column {} is not uint1", field.name()));
	}
	field_type.sumtype = Some(id);
	Ok(Arc::new(to_field(field.name(), &field_type).with_nullable(field.is_nullable())))
}

pub fn batch_with(
	schema: &SchemaRef,
	columns: Vec<(FieldRef, ArrayRef)>,
	row_count: usize,
) -> Result<RecordBatch, ValueError> {
	let reusable = schema.fields().len() == columns.len()
		&& schema
			.fields()
			.iter()
			.zip(&columns)
			.all(|(cached, (field, _))| Arc::ptr_eq(cached, field) || cached == field);
	if !reusable {
		return assemble(columns, schema.metadata().clone(), row_count);
	}
	RecordBatch::try_new_with_options(
		schema.clone(),
		columns.into_iter().map(|(_, array)| array).collect(),
		&RecordBatchOptions::new().with_row_count(Some(row_count)),
	)
	.map_err(frame_error)
}

pub fn empty_batch() -> RecordBatch {
	RecordBatch::new_empty(Arc::new(Schema::empty()))
}

pub fn single_row<'a>(values: impl IntoIterator<Item = (&'a str, Value)>) -> Result<RecordBatch, ValueError> {
	batch(values.into_iter().map(|(name, value)| from_one(name, value)).collect())
}

pub fn from_rows(names: &[&str], rows: &[Vec<Value>]) -> Result<RecordBatch, ValueError> {
	let mut builders: Vec<ColumnBuilder> = (0..names.len())
		.map(|i| match rows.iter().map(|row| &row[i]).find(|value| !matches!(value, Value::None { .. })) {
			Some(value) => ColumnBuilder::with_capacity(value.get_type(), rows.len()),
			None => ColumnBuilder::untyped_none(),
		})
		.collect();

	for row in rows {
		assert_eq!(row.len(), names.len(), "row length does not match column count");
		for (builder, value) in builders.iter_mut().zip(row) {
			builder.push_value(value.clone());
		}
	}

	batch(names.iter().zip(builders).map(|(name, builder)| builder.finish(name)).collect())
}

pub fn try_from_records(param: &str, records: &[Value]) -> Result<RecordBatch, ValueError> {
	let Some(Value::Record(first_fields)) = records.first() else {
		return Ok(empty_batch());
	};
	let names: Vec<String> = first_fields.iter().map(|(name, _)| name.clone()).collect();

	let mut rows = Vec::with_capacity(records.len());
	for (row, record) in records.iter().enumerate() {
		let Value::Record(fields) = record else {
			return Err(record_shape_error(param, row, "is not a record"));
		};
		if let Some((extra, _)) = fields.iter().find(|(name, _)| !names.contains(name)) {
			return Err(record_shape_error(param, row, &format!("has unexpected field `{extra}`")));
		}
		let mut ordered = Vec::with_capacity(names.len());
		for name in &names {
			let value = fields
				.iter()
				.find(|(field_name, _)| field_name == name)
				.ok_or_else(|| record_shape_error(param, row, &format!("is missing field `{name}`")))?
				.1
				.clone();
			ordered.push(value);
		}
		rows.push(ordered);
	}

	let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
	from_rows(&name_refs, &rows)
}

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

pub fn empty_for(columns: &[CatalogColumn]) -> Result<RecordBatch, ValueError> {
	batch(columns
		.iter()
		.map(|column| ColumnBuilder::with_capacity(column.constraint.get_type(), 0).finish(&column.name))
		.collect())
}

pub fn append(left: &RecordBatch, right: &RecordBatch) -> Result<RecordBatch, ValueError> {
	concat(&[left.clone(), right.clone()])
}

pub fn concat(batches: &[RecordBatch]) -> Result<RecordBatch, ValueError> {
	let mut parts: Vec<&RecordBatch> = Vec::with_capacity(batches.len());
	for batch in batches {
		match parts.first() {
			None => parts.push(batch),
			Some(_) if batch.num_rows() == 0 => {}
			Some(lead) if lead.num_columns() == 0 => parts = vec![batch],
			Some(lead) => {
				check_joinable(lead, batch)?;
				parts.push(batch);
			}
		}
	}
	let Some((lead, rest)) = parts.split_first() else {
		return Ok(empty_batch());
	};
	if rest.is_empty() {
		return Ok((*lead).clone());
	}
	let schema = lead.schema_ref();
	if rest.iter().all(|part| part.schema_ref() == schema) {
		return concat_batches(schema, parts.iter().copied()).map_err(frame_error);
	}
	let mut columns = Vec::with_capacity(lead.num_columns());
	for index in 0..lead.num_columns() {
		let views = parts
			.iter()
			.map(|part| ColumnView::try_from((part.column(index), part.schema_ref().field(index))))
			.collect::<Result<Vec<_>, ValueError>>()?;
		columns.push(unify(schema.field(index).name(), &views)?);
	}
	assemble(columns, schema.metadata().clone(), parts.iter().map(|part| part.num_rows()).sum())
}

pub fn concat_columns(columns: &[(FieldRef, ArrayRef)]) -> Result<(FieldRef, ArrayRef), ValueError> {
	let Some(((field, array), rest)) = columns.split_first() else {
		return internal_err!("concat_columns needs at least one column");
	};
	if rest.is_empty() {
		return Ok((field.clone(), array.clone()));
	}
	if rest.iter().all(|(other, _)| other == field) {
		let arrays: Vec<&dyn Array> = columns.iter().map(|(_, array)| array.as_ref()).collect();
		return Ok((field.clone(), concat_arrays(&arrays).map_err(frame_error)?));
	}
	let views = columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
	unify(field.name(), &views)
}

pub fn head(batch: &RecordBatch, n: usize) -> RecordBatch {
	batch.slice(0, n.min(batch.num_rows()))
}

pub fn filter(batch: &RecordBatch, mask: &BooleanBuffer) -> Result<RecordBatch, ValueError> {
	let predicate = kernel::shared_predicate(mask, batch.num_rows());
	let columns = batch
		.columns()
		.iter()
		.map(|column| predicate.filter(column.as_ref()))
		.collect::<Result<Vec<_>, _>>()
		.map_err(frame_error)?;
	RecordBatch::try_new_with_options(
		batch.schema(),
		columns,
		&RecordBatchOptions::new().with_row_count(Some(predicate.count())),
	)
	.map_err(frame_error)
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

pub fn take_rows(batch: &RecordBatch, indices: &[usize]) -> Result<RecordBatch, ValueError> {
	kernel::rows_in_range(indices, batch.num_rows())?;
	let indices = UInt64Array::from_iter_values(indices.iter().map(|&index| index as u64));
	let columns = batch
		.columns()
		.iter()
		.map(|column| take(column.as_ref(), &indices, None))
		.collect::<Result<Vec<_>, _>>()
		.map_err(frame_error)?;
	RecordBatch::try_new_with_options(
		batch.schema(),
		columns,
		&RecordBatchOptions::new().with_row_count(Some(indices.len())),
	)
	.map_err(frame_error)
}

pub(crate) fn gather(sources: &[&RecordBatch], picks: &[(usize, usize)]) -> Result<RecordBatch, ValueError> {
	let Some(lead) = sources.first() else {
		return Ok(empty_batch());
	};
	let schema = lead.schema_ref();
	if sources.iter().all(|source| source.schema_ref() == schema) {
		let columns = (0..lead.num_columns())
			.map(|index| {
				let arrays: Vec<&dyn Array> =
					sources.iter().map(|source| source.column(index).as_ref()).collect();
				kernel::picked(&arrays, picks)
			})
			.collect();
		return RecordBatch::try_new_with_options(
			schema.clone(),
			columns,
			&RecordBatchOptions::new().with_row_count(Some(picks.len())),
		)
		.map_err(frame_error);
	}
	let mut rows_of: Vec<Vec<usize>> = vec![Vec::new(); sources.len()];
	let mut slot_of: Vec<(usize, usize)> = Vec::with_capacity(picks.len());
	for &(source, row) in picks {
		slot_of.push((source, rows_of[source].len()));
		rows_of[source].push(row);
	}
	let mut offsets: Vec<usize> = Vec::with_capacity(sources.len());
	let mut parts: Vec<RecordBatch> = Vec::with_capacity(sources.len());
	let mut next = 0;
	for (source, rows) in sources.iter().zip(&rows_of) {
		offsets.push(next);
		next += rows.len();
		if !rows.is_empty() {
			parts.push(take_rows(source, rows)?);
		}
	}
	let glued = concat(&parts)?;
	let order: Vec<usize> = slot_of.iter().map(|&(source, at)| offsets[source] + at).collect();
	take_rows(&glued, &order)
}

pub fn take_rows_or_none(batch: &RecordBatch, picks: &[Option<usize>]) -> Result<RecordBatch, ValueError> {
	kernel::rows_in_range(&picks.iter().flatten().copied().collect::<Vec<_>>(), batch.num_rows())?;
	let pairs: Vec<(usize, usize)> = picks.iter().map(|pick| pick.map_or((1, 0), |index| (0, index))).collect();
	let schema = batch.schema_ref();
	let mut columns = Vec::with_capacity(batch.num_columns());
	for (field, array) in schema.fields().iter().zip(batch.columns()) {
		let mut field_type = from_field(field)?;
		let filler = match &field_type.value_type {
			Some(ty) => none_filler(ty, array.data_type()),
			None => new_null_array(array.data_type(), 1),
		};
		let taken = kernel::picked(&[array.as_ref(), filler.as_ref()], &pairs);
		let field = match taken.logical_null_count() > 0 && !field.is_nullable() {
			true => {
				field_type.value_type =
					field_type.value_type.map(|value_type| ValueType::Option(Box::new(value_type)));
				Arc::new(to_field(field.name(), &field_type))
			}
			false => field.clone(),
		};
		columns.push((field, taken));
	}
	assemble(columns, schema.metadata().clone(), picks.len())
}

pub fn scalar_value(batch: &RecordBatch) -> Result<Value, ValueError> {
	let user = user_views(batch)?;
	if user.len() != 1 {
		return internal_err!("scalar_value() requires exactly 1 column, got {}", user.len());
	}
	if batch.num_rows() != 1 {
		return internal_err!("scalar_value() requires exactly 1 row, got {}", batch.num_rows());
	}
	Ok(user[0].get_value(0))
}

pub fn scalar_value_type(batch: &RecordBatch, value: &Value) -> Result<ValueType, ValueError> {
	let user = user_views(batch)?;
	if user.len() != 1 {
		return internal_err!("scalar_value_type() requires exactly 1 column, got {}", user.len());
	}
	Ok(match user[0].get_type() {
		ValueType::Option(inner) if *inner == value.get_type() => ValueType::Option(inner),
		_ => value.get_type(),
	})
}

pub fn is_scalar(batch: &RecordBatch) -> bool {
	batch.schema_ref().fields().iter().filter(|field| !is_system_field(field)).count() == 1 && batch.num_rows() == 1
}

pub fn group_by(batch: &RecordBatch, keys: &[&str], dict: &mut GroupKeyDict) -> Result<GroupRows, ValueError> {
	let schema = batch.schema_ref();
	let mut key_views = Vec::with_capacity(keys.len());
	for &key in keys {
		let index = schema
			.fields()
			.iter()
			.position(|field| field.name() == key)
			.or_else(|| sumtype_tag_index(batch, key))
			.ok_or_else(|| {
				ValueError::from(CoreError::FrameError {
					message: format!("Column '{}' not found", key),
				})
			})?;
		key_views.push(ColumnView::try_from((batch.column(index), schema.field(index)))?);
	}
	group_rows(&key_views, batch.num_rows(), dict)
}

pub fn reattach_dictionary_ids(batch: RecordBatch, from: &RecordBatch) -> Result<RecordBatch, ValueError> {
	let schema = batch.schema();
	let mut columns = Vec::with_capacity(batch.num_columns());
	for (field, array) in schema.fields().iter().zip(batch.columns()) {
		let view = ColumnView::try_from((array, field.as_ref()))?;
		let source = match view.data {
			ViewData::DictionaryId {
				dictionary_id: None,
				..
			} => column_view(from, field.name())?,
			_ => None,
		};
		let field = match source.map(|source| source.data) {
			Some(ViewData::DictionaryId {
				dictionary_id: source_id,
				..
			}) => {
				let mut field_type = from_field(field)?;
				field_type.dictionary_id = source_id;
				Arc::new(to_field(field.name(), &field_type))
			}
			_ => field.clone(),
		};
		columns.push((field, array.clone()));
	}
	assemble(columns, schema.metadata().clone(), batch.num_rows())
}

pub fn data_size(batch: &RecordBatch) -> Result<usize, ValueError> {
	Ok(views(batch)?.iter().map(view_data_size).sum())
}

fn view_data_size(view: &ColumnView<'_>) -> usize {
	match &view.data {
		ViewData::Digest {
			container,
			..
		} => {
			varlen_size(*container)
				+ digest_array::iter(container)
					.flatten()
					.map(|digest| mem::size_of::<Digest>() + digest.heap_size())
					.sum::<usize>()
		}
		ViewData::Bool(a) => a.len(),
		ViewData::Decimal(DecimalView::Decimal128(d)) => primitive_size(*d),
		ViewData::Decimal(DecimalView::Decimal256(d)) => primitive_size(*d),
		ViewData::None {
			..
		} => 0,
		ViewData::Float4(a) => primitive_size(*a),
		ViewData::Float8(a) => primitive_size(*a),
		ViewData::Int1(a) => primitive_size(*a),
		ViewData::Int2(a) => primitive_size(*a),
		ViewData::Int4(a) => primitive_size(*a),
		ViewData::Int8(a) => primitive_size(*a),
		ViewData::Uint1(a) => primitive_size(*a),
		ViewData::Uint2(a) => primitive_size(*a),
		ViewData::Uint4(a) => primitive_size(*a),
		ViewData::Uint8(a) => primitive_size(*a),
		ViewData::Date(t) => primitive_size(*t),
		ViewData::DateTime(t) => primitive_size(*t),
		ViewData::Time(t) => primitive_size(*t),
		ViewData::Duration(t) => primitive_size(*t),
		ViewData::IdentityId(u)
		| ViewData::Uuid4(u)
		| ViewData::Uuid7(u)
		| ViewData::Int16(u)
		| ViewData::Uint16(u)
		| ViewData::DictionaryId {
			container: u,
			..
		} => u.len() * u.value_length() as usize,
		ViewData::Utf8 {
			container: v,
			..
		}
		| ViewData::Enum {
			container: v,
			..
		} => varlen_size(*v),
		ViewData::Blob {
			container: v,
			..
		}
		| ViewData::Any {
			container: v,
			..
		} => varlen_size(*v),
	}
}

fn primitive_size<A: ArrowPrimitiveType>(array: &PrimitiveArray<A>) -> usize {
	array.len() * mem::size_of::<A::Native>()
}

fn varlen_size<T: ByteArrayType<Offset = i64>>(array: &GenericByteArray<T>) -> usize {
	let offsets = array.value_offsets();
	let payload = offsets[offsets.len() - 1] - offsets[0];
	usize::try_from(payload).unwrap_or_else(|_| panic!("negative payload length {payload} in a byte array"))
		+ array.len() * mem::size_of::<i64>()
}

pub fn views(batch: &RecordBatch) -> Result<Vec<ColumnView<'_>>, ValueError> {
	batch.schema_ref()
		.fields()
		.iter()
		.zip(batch.columns())
		.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
		.collect()
}

pub(crate) fn frame_error(error: ArrowError) -> ValueError {
	CoreError::FrameError {
		message: error.to_string(),
	}
	.into()
}

fn user_views(batch: &RecordBatch) -> Result<Vec<ColumnView<'_>>, ValueError> {
	Ok(views(batch)?.into_iter().filter(|view| !is_system_field(view.field)).collect())
}

fn assemble(
	columns: Vec<(FieldRef, ArrayRef)>,
	metadata: HashMap<String, String>,
	row_count: usize,
) -> Result<RecordBatch, ValueError> {
	let (fields, arrays): (Vec<FieldRef>, Vec<ArrayRef>) = columns.into_iter().unzip();
	RecordBatch::try_new_with_options(
		Arc::new(Schema::new_with_metadata(fields, metadata)),
		arrays,
		&RecordBatchOptions::new().with_row_count(Some(row_count)),
	)
	.map_err(frame_error)
}

fn check_joinable(lead: &RecordBatch, part: &RecordBatch) -> Result<(), ValueError> {
	if lead.num_columns() != part.num_columns() {
		return Err(CoreError::FrameError {
			message: "mismatched column count".to_string(),
		}
		.into());
	}
	for (index, (lead_field, part_field)) in
		lead.schema_ref().fields().iter().zip(part.schema_ref().fields()).enumerate()
	{
		if lead_field.name() != part_field.name() {
			return Err(CoreError::FrameError {
				message: format!(
					"column name mismatch at index {}: '{}' vs '{}'",
					index,
					lead_field.name(),
					part_field.name(),
				),
			}
			.into());
		}
	}
	Ok(())
}

fn unify(name: &str, views: &[ColumnView]) -> Result<(FieldRef, ArrayRef), ValueError> {
	let Some((lead, rest)) = views.split_first() else {
		return internal_err!("column {} has no parts to concat", name);
	};
	let mut builder = ColumnBuilder::from_view(lead);
	for view in rest {
		builder.extend(view)?;
	}
	let (field, array) = builder.finish(name);
	let sumtype = from_field(lead.field)?.sumtype;
	let shared = rest
		.iter()
		.map(|view| from_field(view.field).map(|t| t.sumtype == sumtype))
		.collect::<Result<Vec<_>, ValueError>>()?;
	match sumtype {
		Some(id) if shared.into_iter().all(|same| same) => Ok((mark_field(&field, id)?, array)),
		_ => Ok((field, array)),
	}
}

fn record_shape_error(param: &str, row: usize, detail: &str) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: "PARAM_001".to_string(),
		message: format!("parameter `{param}` row {row} {detail}"),
		label: Some("row shape mismatch".to_string()),
		help: Some("every row in a list-of-records parameter must share the same fields as row 0".to_string()),
		..Default::default()
	}))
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
		(TypedBuilder::Bool(builder), ValueType::Boolean) => {
			builder.append_value(shape.get::<bool>(bytes, index));
		}
		(TypedBuilder::Float4(builder), ValueType::Float4) => match shape.get::<f32>(bytes, index) {
			value if value.is_nan() => column.push_none(),
			value => builder.append_value(OrderedF32::canonical(value)),
		},
		(TypedBuilder::Float8(builder), ValueType::Float8) => match shape.get::<f64>(bytes, index) {
			value if value.is_nan() => column.push_none(),
			value => builder.append_value(OrderedF64::canonical(value)),
		},
		(TypedBuilder::Int1(builder), ValueType::Int1) => {
			builder.append_value(shape.get::<i8>(bytes, index));
		}
		(TypedBuilder::Int2(builder), ValueType::Int2) => {
			builder.append_value(shape.get::<i16>(bytes, index));
		}
		(TypedBuilder::Int4(builder), ValueType::Int4) => {
			builder.append_value(shape.get::<i32>(bytes, index));
		}
		(TypedBuilder::Int8(builder), ValueType::Int8) => {
			builder.append_value(shape.get::<i64>(bytes, index));
		}
		(TypedBuilder::Int16(builder), ValueType::Int16) => {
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
		(TypedBuilder::Uint1(builder), ValueType::Uint1) => {
			builder.append_value(shape.get::<u8>(bytes, index));
		}
		(TypedBuilder::Uint2(builder), ValueType::Uint2) => {
			builder.append_value(shape.get::<u16>(bytes, index));
		}
		(TypedBuilder::Uint4(builder), ValueType::Uint4) => {
			builder.append_value(shape.get::<u32>(bytes, index));
		}
		(TypedBuilder::Uint8(builder), ValueType::Uint8) => {
			builder.append_value(shape.get::<u64>(bytes, index));
		}
		(TypedBuilder::Uint16(builder), ValueType::Uint16) => {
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

#[cfg(test)]
pub mod tests;
