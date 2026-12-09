// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use std::mem::discriminant;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{FieldRef, Schema};
use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	interface::change::{BatchChange, BatchDiff, BatchDiffs, Change, ChangeOrigin, Diff, Diffs},
	internal_error,
	value::{
		batch::batch,
		column::{builder::ColumnBuilder, factory::none},
	},
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		column_view::ColumnView,
		system_columns::{SystemColumn, stamp_system_columns, with_system_column},
		value_type::{
			ValueType,
			field::{FieldType, from_field, named},
		},
	},
};
use smallvec::SmallVec;

use crate::{Function, Prepared, Procedure, context::FunctionContext, error::RoutineError, output::ProcedureOutput};

pub fn result_type(function: &dyn Function, input_types: &[ValueType]) -> ValueType {
	let args: Vec<(ValueType, bool)> = input_types
		.iter()
		.map(|value_type| (value_type.inner_type().clone(), value_type.is_option()))
		.collect();
	function.return_type_of(&args)
}

pub fn rows_batch(output: &[(String, ValueType)], rows: &[Row]) -> Result<RecordBatch, RoutineError> {
	overlay_batch(output.iter().enumerate(), rows)
}

pub fn procedure_batch(procedure: &dyn Procedure, output: ProcedureOutput) -> Result<RecordBatch, RoutineError> {
	assert_declared_columns(procedure, &output)?;
	let row_numbers = output.columns.iter().position(|(name, _)| name == SystemColumn::RowNumbers.name());
	let user = output.columns.iter().enumerate().filter(|(index, _)| Some(*index) != row_numbers);
	let batch = overlay_batch(user, &output.rows)?;
	match row_numbers {
		Some(index) => {
			let (_, array) = overlay_column(index, &output.columns[index], &output.rows)?;
			Ok(with_system_column(batch, SystemColumn::RowNumbers, array)?)
		}
		None => Ok(batch),
	}
}

fn overlay_batch<'c>(
	columns: impl Iterator<Item = (usize, &'c (String, ValueType))>,
	rows: &[Row],
) -> Result<RecordBatch, RoutineError> {
	let columns = columns
		.map(|(index, column)| overlay_column(index, column, rows))
		.collect::<Result<Vec<_>, RoutineError>>()?;
	Ok(batch(columns)?)
}

fn overlay_column(
	index: usize,
	(name, value_type): &(String, ValueType),
	rows: &[Row],
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let slot = RowSlot::Overlay(RowOverlayIndex::try_from(index)?);
	let is_untyped_none = *value_type.inner_type() == ValueType::Any
		&& rows.iter().all(|row| matches!(row.value(slot), Value::None { .. }));
	if is_untyped_none {
		return Ok(none(name, rows.len()));
	}
	let mut builder = ColumnBuilder::with_capacity(value_type.clone(), rows.len());
	for row in rows {
		builder.try_push_value(row.value(slot))?;
	}
	Ok(builder.finish(name))
}

pub fn call_value(
	function: &dyn Function,
	ctx: &mut FunctionContext<'_>,
	args: &[Value],
	prepared: Option<&Prepared>,
	declared: &ValueType,
) -> Result<Value, RoutineError> {
	if function.propagates_options() && args.iter().any(|value| matches!(value, Value::None { .. })) {
		return Ok(Value::none_of(declared.inner_type().clone()));
	}
	let value = function.execute_prepared(ctx, args, prepared)?;
	assert_declared(function, &value, declared);
	Ok(value)
}

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
fn assert_declared(function: &dyn Function, value: &Value, declared: &ValueType) {
	reifydb_assertions! {
		let inner = declared.inner_type();
		if *inner != ValueType::Any {
			match value {
				Value::None { .. } => assert!(
					declared.is_option(),
					"routine {} answered a none, the plan declared {declared:?}",
					function.info().name
				),
				defined => assert_eq!(
					discriminant(&defined.get_type()),
					discriminant(inner),
					"routine {} answered {defined:?}, the plan declared {declared:?}",
					function.info().name
				),
			}
		}
	}
}

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
fn assert_declared_columns(procedure: &dyn Procedure, output: &ProcedureOutput) -> Result<(), RoutineError> {
	reifydb_assertions! {
		if let Some(declared) = procedure.output() {
			let name = &procedure.info().name;
			let answered_names: Vec<&str> = output.columns.iter().map(|(column, _)| column.as_str()).collect();
			let declared_names: Vec<&str> = declared.iter().map(|(column, _)| column.as_str()).collect();
			assert_eq!(
				answered_names, declared_names,
				"procedure {name} answered columns {answered_names:?}, it declared {declared_names:?}"
			);
			for (index, ((column, answered), (_, declared))) in output.columns.iter().zip(&declared).enumerate() {
				let inner = declared.inner_type();
				if *inner == ValueType::Any {
					continue;
				}
				assert_eq!(
					discriminant(answered.inner_type()),
					discriminant(inner),
					"procedure {name} answered column {column} as {answered:?}, it declared {declared:?}"
				);
				let slot = RowSlot::Overlay(RowOverlayIndex::try_from(index)?);
				let answered_none = output.rows.iter().any(|row| matches!(row.value(slot), Value::None { .. }));
				assert!(
					!answered_none || declared.is_option(),
					"procedure {name} answered a none in column {column}, it declared {declared:?}"
				);
			}
		}
	}
	Ok(())
}

pub fn collect_batch(layout: &RowLayout, rows: &[Row]) -> Result<RecordBatch, ValueError> {
	rows_batch_of(layout, rows, false)
}

pub fn collect_chunk(layout: &RowLayout, rows: &[Row]) -> Result<RecordBatch, ValueError> {
	rows_batch_of(layout, rows, true)
}

fn rows_batch_of(layout: &RowLayout, rows: &[Row], keep_time: bool) -> Result<RecordBatch, ValueError> {
	let user: Vec<&LayoutColumn> = layout.user_columns().collect();
	let output: Vec<(String, ValueType)> = user
		.iter()
		.map(|column| Ok((column.name.clone(), resolved_type(column, rows)?)))
		.collect::<Result<_, ValueError>>()?;
	let projected: Vec<Row> = rows
		.iter()
		.map(|row| {
			Row::new(
				SmallVec::new(),
				user.iter().map(|column| storage_value(row.value(column.slot))).collect(),
			)
		})
		.collect();
	let built = rows_batch(&output, &projected)?;
	let mut columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(user.len());
	for (column, (field, array)) in user.iter().zip(built.schema_ref().fields().iter().zip(built.columns())) {
		let declared = declared_field(from_field(field)?, &column.field_type);
		let declared = match array.null_count() > 0 {
			true => optional_field(declared),
			false => declared,
		};
		columns.push(named(&column.name, declared, array.clone()));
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
		.filter(|(_, column)| {
			keep_time
				|| rows.is_empty() || rows
				.iter()
				.any(|row| !matches!(row.value(column.slot), Value::None { .. }))
		})
		.map(|(system, column)| {
			let value_type = column.field_type.value_type.clone().unwrap_or(system.ty());
			let mut builder = ColumnBuilder::with_capacity(value_type, rows.len());
			for row in rows {
				builder.try_push_value(row.value(column.slot))?;
			}
			let (_, array) = builder.finish(system.name());
			Ok((system, array))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	match stamps.is_empty() {
		true => Ok(assembled),
		false => stamp_system_columns(assembled, stamps),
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
	let rows = (0..batch.num_rows())
		.map(|row| Row::new(SmallVec::new(), views.iter().map(|view| view.get_value(row)).collect()))
		.collect();
	Ok((RowLayout::new(columns), rows))
}

pub fn border_layout(layout: &RowLayout) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(layout.columns().iter().map(|column| (column.name.clone(), column.field_type.clone())))
}

pub fn rows_layout(layout: &RowLayout, rows: &[Row]) -> Result<RowLayout, ValueError> {
	let bare = rows.first().is_some_and(|row| row.bases().is_empty());
	let slotted = layout.columns().iter().any(|column| !matches!(column.slot, RowSlot::Overlay(_)));
	match bare && slotted {
		true => border_layout(layout),
		false => Ok(layout.clone()),
	}
}

fn collect_side(layout: &RowLayout, rows: &[Row]) -> Result<RecordBatch, ValueError> {
	collect_batch(&rows_layout(layout, rows)?, rows)
}

pub fn to_batch_change<'a>(
	change: &Change,
	layouts: &dyn Fn(&ChangeOrigin) -> Option<&'a RowLayout>,
) -> Result<BatchChange, ValueError> {
	let diffs = change
		.diffs
		.iter()
		.map(|diff| {
			let origin = diff.origin().unwrap_or(&change.origin);
			let layout = layouts(origin)
				.ok_or_else(|| internal_error!("no input layout for rows from {:?}", origin))?;
			Ok(match diff {
				Diff::Insert {
					post,
					origin,
				} => BatchDiff::Insert {
					post: collect_side(layout, post)?,
					origin: origin.clone(),
				},
				Diff::Update {
					pre,
					post,
					origin,
				} => BatchDiff::update_with_origin(
					collect_side(layout, pre)?,
					collect_side(layout, post)?,
					origin.clone(),
				),
				Diff::Remove {
					pre,
					origin,
				} => BatchDiff::Remove {
					pre: collect_side(layout, pre)?,
					origin: origin.clone(),
				},
			})
		})
		.collect::<Result<BatchDiffs, ValueError>>()?;
	Ok(BatchChange {
		origin: change.origin.clone(),
		diffs,
		version: change.version,
		changed_at: change.changed_at,
	})
}

pub fn from_batch_change(change: BatchChange, layout: &RowLayout) -> Result<Change, ValueError> {
	let diffs = change
		.diffs
		.into_iter()
		.map(|diff| from_batch_diff(diff, layout))
		.collect::<Result<Diffs, ValueError>>()?;
	Ok(Change {
		origin: change.origin,
		diffs,
		version: change.version,
		changed_at: change.changed_at,
	})
}

pub fn from_batch_diff(diff: BatchDiff, layout: &RowLayout) -> Result<Diff, ValueError> {
	Ok(match diff {
		BatchDiff::Insert {
			post,
			origin,
		} => Diff::Insert {
			post: remap_rows(&post, layout)?.into(),
			origin,
		},
		BatchDiff::Update {
			pre,
			post,
			origin,
		} => Diff::update_with_origin(remap_rows(&pre, layout)?, remap_rows(&post, layout)?, origin),
		BatchDiff::Remove {
			pre,
			origin,
		} => Diff::Remove {
			pre: remap_rows(&pre, layout)?.into(),
			origin,
		},
	})
}

fn remap_rows(batch: &RecordBatch, layout: &RowLayout) -> Result<Vec<Row>, ValueError> {
	let (split, rows) = split_batch(batch)?;
	let sources: Vec<Option<RowSlot>> = layout
		.columns()
		.iter()
		.map(|column| split.columns().iter().find(|found| found.name == column.name).map(|found| found.slot))
		.collect();
	Ok(rows.iter()
		.map(|row| {
			Row::new(
				SmallVec::new(),
				sources.iter()
					.zip(layout.columns())
					.map(|(source, column)| match source {
						Some(slot) => row.value(*slot),
						None => Value::none_of(
							column.field_type
								.value_type
								.as_ref()
								.map(|value_type| value_type.inner_type().clone())
								.unwrap_or(ValueType::Any),
						),
					})
					.collect(),
			)
		})
		.collect())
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

pub fn storage_value(value: Value) -> Value {
	match value {
		Value::Enum(variant) => Value::Utf8(variant.variant),
		other => other,
	}
}

fn resolved_type(column: &LayoutColumn, rows: &[Row]) -> Result<ValueType, ValueError> {
	let declared = storage_type(&column.field_type);
	if *declared.inner_type() != ValueType::Any {
		return Ok(declared);
	}
	let mut found: Option<ValueType> = None;
	let mut optional = false;
	for row in rows {
		match storage_value(row.value(column.slot)) {
			Value::None {
				..
			} => optional = true,
			value => {
				let value_type = value.get_type();
				match &found {
					None => found = Some(value_type),
					Some(known) if *known == value_type => {}
					Some(known) => {
						return Err(internal_error!(
							"column {} declared any holds {} and {} values",
							column.name,
							known,
							value_type
						));
					}
				}
			}
		}
	}
	Ok(match (found, optional) {
		(None, _) => declared,
		(Some(value_type), true) => ValueType::Option(Box::new(value_type)),
		(Some(value_type), false) => value_type,
	})
}

fn optional_field(field_type: FieldType) -> FieldType {
	FieldType {
		value_type: field_type.value_type.clone().map(|value_type| match value_type {
			ValueType::Option(_) => value_type,
			bare => ValueType::Option(Box::new(bare)),
		}),
		..field_type
	}
}

fn declared_field(built: FieldType, declared: &FieldType) -> FieldType {
	let Some(declared_type) = declared.value_type.as_ref() else {
		return built;
	};
	if *declared_type.inner_type() == ValueType::Any {
		return built;
	}
	if let ValueType::Enum(name) = declared_type.inner_type() {
		let enum_type = ValueType::Enum(name.clone());
		return FieldType {
			value_type: Some(match declared_type.is_option() {
				true => ValueType::Option(Box::new(enum_type)),
				false => enum_type,
			}),
			..FieldType::default()
		};
	}
	declared.clone()
}
