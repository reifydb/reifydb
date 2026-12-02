// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, FieldRef, Schema, SchemaRef};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{
		Value,
		column_view::ColumnView,
		sumtype::SumTypeId,
		system_columns::is_system_field,
		value_type::{
			ValueType,
			field::{from_field, to_field},
		},
	},
};

use crate::{
	error::CoreError,
	interface::catalog::column::Column as CatalogColumn,
	internal_error,
	value::column::{builder::ColumnBuilder, factory::from_one},
};
pub mod combine;
pub mod encoded;
pub mod group;
pub mod scalar;
pub mod select;
pub mod size;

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

pub fn empty_for(columns: &[CatalogColumn]) -> Result<RecordBatch, ValueError> {
	batch(columns
		.iter()
		.map(|column| ColumnBuilder::with_capacity(column.constraint.get_type(), 0).finish(&column.name))
		.collect())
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

fn record_shape_error(param: &str, row: usize, detail: &str) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: "PARAM_001".to_string(),
		message: format!("parameter `{param}` row {row} {detail}"),
		label: Some("row shape mismatch".to_string()),
		help: Some("every row in a list-of-records parameter must share the same fields as row 0".to_string()),
		..Default::default()
	}))
}

#[cfg(test)]
pub mod tests;
