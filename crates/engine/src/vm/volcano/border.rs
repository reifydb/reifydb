// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{FieldRef, Schema};
use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	internal_error,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_evaluate::tree::row::overlay_row;
use reifydb_routine_abi::value_call::rows_batch;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::ColumnView,
		system_columns::{SystemColumn, stamp_system_columns},
		value_type::{
			ValueType,
			field::{FieldType, from_field, named},
		},
	},
};

use crate::vm::volcano::query::{QueryContext, QueryNode};

pub fn collect_batch(layout: &RowLayout, rows: &[Row]) -> Result<RecordBatch, ValueError> {
	rows_batch_of(layout, rows, false)
}

pub(crate) fn collect_chunk(layout: &RowLayout, rows: &[Row]) -> Result<RecordBatch, ValueError> {
	rows_batch_of(layout, rows, true)
}

fn rows_batch_of(layout: &RowLayout, rows: &[Row], keep_time: bool) -> Result<RecordBatch, ValueError> {
	let user: Vec<&LayoutColumn> = layout.user_columns().collect();
	let output: Vec<(String, ValueType)> =
		user.iter().map(|column| (column.name.clone(), storage_type(&column.field_type))).collect();
	let projected: Vec<Row> = rows
		.iter()
		.map(|row| overlay_row(user.iter().map(|column| storage_value(row.value(column.slot)))))
		.collect();
	let built = rows_batch(&output, &projected)?;
	let mut columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(user.len());
	for (column, (field, array)) in user.iter().zip(built.schema_ref().fields().iter().zip(built.columns())) {
		columns.push(named(&column.name, with_details(from_field(field)?, &column.field_type), array.clone()));
	}
	let assembled = match columns.is_empty() {
		true => RecordBatch::try_new_with_options(
			Arc::new(Schema::empty()),
			Vec::new(),
			&RecordBatchOptions::new().with_row_count(Some(rows.len())),
		)
		.map_err(|error| internal_error!("collect rows: {}", error))?,
		false => batch(columns)?,
	};
	let stamps = layout
		.columns()
		.iter()
		.filter_map(|column| SystemColumn::from_name(&column.name).map(|system| (system, column)))
		.filter(|(system, column)| {
			*system != SystemColumn::Time
				|| keep_time || rows.is_empty()
				|| rows.iter().any(|row| !matches!(row.value(column.slot), Value::None { .. }))
		})
		.map(|(system, column)| {
			let value_type = column.field_type.value_type.clone().unwrap_or(system.ty());
			let mut builder = ColumnBuilder::with_capacity(value_type, rows.len());
			for row in rows {
				builder.push_value(row.value(column.slot));
			}
			let (_, array) = builder.finish(system.name());
			(system, array)
		})
		.collect::<Vec<_>>();
	match stamps.is_empty() {
		true => Ok(assembled),
		false => stamp_system_columns(assembled, stamps),
	}
}

pub fn next_batch<N: QueryNode + ?Sized>(
	node: &mut N,
	rx: &mut Transaction<'_>,
	ctx: &mut QueryContext,
) -> Result<Option<RecordBatch>, ValueError> {
	let mut rows = Vec::new();
	while (rows.len() as u64) < ctx.batch_size.max(1) {
		match node.next(rx, ctx)? {
			Some(row) => rows.push(row),
			None => break,
		}
	}
	match rows.is_empty() {
		true => Ok(None),
		false => Ok(Some(collect_batch(node.layout(), &rows)?)),
	}
}

pub fn split_batch(batch: &RecordBatch) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let schema = batch.schema_ref();
	let mut columns = Vec::with_capacity(batch.num_columns());
	let mut views = Vec::with_capacity(batch.num_columns());
	for (index, (field, array)) in schema.fields().iter().zip(batch.columns()).enumerate() {
		columns.push(LayoutColumn {
			name: field.name().clone(),
			field_type: from_field(field)?,
			slot: RowSlot::Overlay(RowOverlayIndex::try_from(index)?),
		});
		views.push(ColumnView::try_from((array, field.as_ref()))?);
	}
	let rows = (0..batch.num_rows()).map(|row| overlay_row(views.iter().map(|view| view.get_value(row)))).collect();
	Ok((RowLayout::new(columns), rows))
}

fn storage_type(field_type: &FieldType) -> ValueType {
	match &field_type.value_type {
		None => ValueType::Any,
		Some(ValueType::Enum(_)) => ValueType::Utf8,
		Some(ValueType::Option(inner)) if matches!(inner.as_ref(), ValueType::Enum(_)) => {
			ValueType::Option(Box::new(ValueType::Utf8))
		}
		Some(value_type) => value_type.clone(),
	}
}

fn storage_value(value: Value) -> Value {
	match value {
		Value::Enum(variant) => Value::Utf8(variant.variant),
		other => other,
	}
}

fn with_details(built: FieldType, declared: &FieldType) -> FieldType {
	let Some(value_type) = built.value_type.clone() else {
		return built;
	};
	let optional = value_type.is_option();
	let bare = value_type.inner_type().clone();
	if let Some(ValueType::Enum(name)) = declared.value_type.as_ref().map(ValueType::inner_type)
		&& bare == ValueType::Utf8
	{
		let enum_type = ValueType::Enum(name.clone());
		return FieldType {
			value_type: Some(match optional {
				true => ValueType::Option(Box::new(enum_type)),
				false => enum_type,
			}),
			..FieldType::default()
		};
	}
	FieldType {
		bytes_max: match bare {
			ValueType::Utf8 | ValueType::Blob => declared.bytes_max.or(built.bytes_max),
			_ => built.bytes_max,
		},
		dictionary_id: match bare {
			ValueType::DictionaryId => declared.dictionary_id.or(built.dictionary_id),
			_ => built.dictionary_id,
		},
		sumtype: match bare {
			ValueType::Uint8 => declared.sumtype.or(built.sumtype),
			_ => built.sumtype,
		},
		declared_type: built.declared_type,
		value_type: Some(value_type),
	}
}
