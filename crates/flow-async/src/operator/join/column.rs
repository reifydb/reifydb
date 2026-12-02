// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, iter::repeat_n, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array, new_null_array};
use arrow_schema::{Field, FieldRef, Schema, SchemaRef};
use reifydb_core::value::{
	batch::{
		batch,
		select::{take_rows, take_rows_or_none},
	},
	column::{
		builder::ColumnBuilder,
		factory::{none, rename},
	},
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		datetime::DateTime,
		row_number::RowNumber,
		system_columns::{SystemColumn, is_system_field, system_column, system_field, user_columns},
		value_type::field::from_field,
	},
};

use crate::operator::{row_times, time_column};

struct CachedBuilder {
	left: SchemaRef,
	right: SchemaRef,
	builder: Arc<JoinedColumnsBuilder>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SequenceColumn {
	Forward,
	Drop,
}

pub(crate) struct JoinedColumnsCache {
	alias: Option<String>,
	natural: bool,
	sequence: SequenceColumn,
	builders: RefCell<Vec<CachedBuilder>>,
}

impl JoinedColumnsCache {
	pub(crate) fn new(alias: Option<String>, natural: bool, sequence: SequenceColumn) -> Self {
		Self {
			alias,
			natural,
			sequence,
			builders: RefCell::new(Vec::new()),
		}
	}

	pub(crate) fn builder(&self, left: &SchemaRef, right: &SchemaRef) -> Arc<JoinedColumnsBuilder> {
		let mut builders = self.builders.borrow_mut();
		if let Some(cached) = builders
			.iter()
			.find(|cached| same_schema(&cached.left, left) && same_schema(&cached.right, right))
		{
			return cached.builder.clone();
		}
		let builder =
			Arc::new(JoinedColumnsBuilder::new(left, right, &self.alias, self.natural, self.sequence));
		builders.push(CachedBuilder {
			left: left.clone(),
			right: right.clone(),
			builder: builder.clone(),
		});
		builder
	}
}

fn same_schema(cached: &SchemaRef, schema: &SchemaRef) -> bool {
	Arc::ptr_eq(cached, schema) || cached == schema
}

pub(crate) struct JoinedColumnsBuilder {
	right_column_names: Vec<String>,

	included_right_cols: Vec<usize>,

	sequence: SequenceColumn,
}

impl JoinedColumnsBuilder {
	pub(crate) fn new(
		left: &Schema,
		right: &Schema,
		alias: &Option<String>,
		natural: bool,
		sequence: SequenceColumn,
	) -> Self {
		let left_names: Vec<String> = left
			.fields()
			.iter()
			.filter(|field| !is_system_field(field))
			.map(|field| field.name().clone())
			.collect();

		let alias_str = alias.as_deref().unwrap_or("other");
		let mut right_column_names = Vec::with_capacity(right.fields().len());
		let mut included_right_cols = Vec::with_capacity(right.fields().len());
		let mut all_names = left_names.clone();

		for (idx, field) in right.fields().iter().enumerate() {
			if is_system_field(field) {
				continue;
			}
			let col_name = field.name().as_str();

			if natural && left_names.iter().any(|ln| ln.as_str() == col_name) {
				continue;
			}

			let prefixed_name = format!("{}_{}", alias_str, col_name);

			let mut final_name = prefixed_name.clone();
			if all_names.contains(&final_name) {
				let mut counter = 2;
				loop {
					let candidate = format!("{}_{}", prefixed_name, counter);
					if !all_names.contains(&candidate) {
						final_name = candidate;
						break;
					}
					counter += 1;
				}
			}

			all_names.push(final_name.clone());
			right_column_names.push(final_name);
			included_right_cols.push(idx);
		}

		Self {
			right_column_names,
			included_right_cols,
			sequence,
		}
	}

	pub(crate) fn schema(&self, left: &Schema, right: &Schema) -> SchemaRef {
		let mut fields: Vec<FieldRef> =
			left.fields().iter().filter(|field| !is_system_field(field)).cloned().collect();
		fields.extend(self
			.included_right_cols
			.iter()
			.zip(self.right_column_names.iter())
			.map(|(&idx, name)| Arc::new(right.field(idx).clone().with_name(name))));
		Arc::new(Schema::new(fields))
	}

	pub(crate) fn join_one_to_many(
		&self,
		row_numbers: &[RowNumber],
		left: &RecordBatch,
		left_idx: usize,
		right: &RecordBatch,
	) -> Result<RecordBatch, ValueError> {
		let right_count = right.num_rows();
		reifydb_assertions! {
			assert_eq!(row_numbers.len(), right_count, "row_numbers must match right row count");
		}

		let left_rows = vec![left_idx; right_count];
		self.assemble(row_numbers, left, &left_rows, self.right_columns(right), row_times(right)?)
	}

	pub(crate) fn join_many_to_one(
		&self,
		row_numbers: &[RowNumber],
		left: &RecordBatch,
		right: &RecordBatch,
		right_idx: usize,
	) -> Result<RecordBatch, ValueError> {
		let left_count = left.num_rows();
		reifydb_assertions! {
			assert_eq!(row_numbers.len(), left_count, "row_numbers must match left row count");
		}

		let left_rows: Vec<usize> = (0..left_count).collect();
		let right_rows = vec![right_idx; left_count];
		let right_time = row_times(right)?.get(right_idx).copied().flatten();
		let right_columns = self.right_columns(&take_rows(right, &right_rows)?);
		self.assemble(row_numbers, left, &left_rows, right_columns, vec![right_time; left_count])
	}

	pub(crate) fn retain_rows(columns: &RecordBatch, keep: &[usize]) -> Result<RecordBatch, ValueError> {
		if keep.len() == columns.num_rows() {
			return Ok(columns.clone());
		}
		take_rows(columns, keep)
	}

	pub(crate) fn join_cartesian(
		&self,
		row_numbers: &[RowNumber],
		left: &RecordBatch,
		left_indices: &[usize],
		right: &RecordBatch,
		right_indices: &[usize],
	) -> Result<RecordBatch, ValueError> {
		let right_count = right_indices.len();
		reifydb_assertions! {
			assert_eq!(
				row_numbers.len(),
				left_indices.len() * right_count,
				"row_numbers must match cartesian product size"
			);
		}

		let right_times = row_times(right)?;
		if let [right_idx] = right_indices {
			let left_count = left_indices.len();
			let time = right_times.get(*right_idx).copied().flatten();
			let right_columns = self.right_columns(&gather(right, &vec![*right_idx; left_count])?);
			return self.assemble(row_numbers, left, left_indices, right_columns, vec![time; left_count]);
		}
		let left_rows: Vec<usize> =
			left_indices.iter().flat_map(|&left_idx| repeat_n(left_idx, right_count)).collect();
		let right_rows: Vec<usize> = left_indices.iter().flat_map(|_| right_indices.iter().copied()).collect();
		let times = right_rows.iter().map(|&right_idx| right_times.get(right_idx).copied().flatten()).collect();
		let right_columns = self.right_columns(&gather(right, &right_rows)?);
		self.assemble(row_numbers, left, &left_rows, right_columns, times)
	}

	pub(crate) fn join_pairs(
		&self,
		row_numbers: &[RowNumber],
		left: &RecordBatch,
		left_indices: &[usize],
		right: &RecordBatch,
		right_indices: &[usize],
	) -> Result<RecordBatch, ValueError> {
		reifydb_assertions! {
			assert_eq!(left_indices.len(), right_indices.len(), "every left row pairs with exactly one right row");
			assert_eq!(row_numbers.len(), left_indices.len(), "row_numbers must match pair count");
		}

		let right_columns = self.right_columns(&gather(right, right_indices)?);
		self.assemble(row_numbers, left, left_indices, right_columns, vec![None; left_indices.len()])
	}

	pub(crate) fn join_slots(
		&self,
		row_numbers: &[RowNumber],
		left: &RecordBatch,
		left_indices: &[usize],
		right: &RecordBatch,
		right_rows: &[Option<usize>],
	) -> Result<RecordBatch, ValueError> {
		reifydb_assertions! {
			assert_eq!(left_indices.len(), right_rows.len(), "every left row names its slot row or none");
			assert_eq!(row_numbers.len(), left_indices.len(), "row_numbers must match left row count");
		}

		let right_times = row_times(right)?;
		let times = right_rows
			.iter()
			.map(|row| row.and_then(|row| right_times.get(row).copied().flatten()))
			.collect();
		let right_columns = self.right_columns(&take_rows_or_none(right, right_rows)?);
		self.assemble(row_numbers, left, left_indices, right_columns, times)
	}

	pub(crate) fn unmatched_left(
		&self,
		row_numbers: &[RowNumber],
		left: &RecordBatch,
		left_indices: &[usize],
		right_shape: &Schema,
	) -> Result<RecordBatch, ValueError> {
		let count = left_indices.len();
		reifydb_assertions! {
			assert_eq!(row_numbers.len(), count, "row_numbers must match indices count");
		}

		let right_columns = self.unmatched_right(right_shape, count)?;
		self.assemble(row_numbers, left, left_indices, right_columns, Vec::new())
	}

	fn right_columns(&self, right: &RecordBatch) -> Vec<(FieldRef, ArrayRef)> {
		self.included_right_cols
			.iter()
			.zip(self.right_column_names.iter())
			.map(|(&idx, name)| {
				rename((right.schema_ref().fields()[idx].clone(), right.column(idx).clone()), name)
			})
			.collect()
	}

	fn unmatched_right(&self, right_shape: &Schema, count: usize) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		self.included_right_cols
			.iter()
			.zip(self.right_column_names.iter())
			.map(|(&idx, name)| none_column(right_shape.field(idx), name, count))
			.collect()
	}

	fn assemble(
		&self,
		row_numbers: &[RowNumber],
		left: &RecordBatch,
		left_rows: &[usize],
		right_columns: Vec<(FieldRef, ArrayRef)>,
		right_times: Vec<Option<DateTime>>,
	) -> Result<RecordBatch, ValueError> {
		let gathered = gather(left, left_rows)?;
		let mut columns: Vec<(FieldRef, ArrayRef)> =
			user_columns(&gathered).map(|(field, array)| (field.clone(), array.clone())).collect();
		columns.extend(right_columns);
		for column in SystemColumn::ALL {
			if column == SystemColumn::Sequence && self.sequence == SequenceColumn::Drop {
				continue;
			}
			let array = match column {
				SystemColumn::RowNumbers => Some(Arc::new(UInt64Array::from_iter_values(
					row_numbers.iter().map(|number| number.value()),
				)) as ArrayRef),
				SystemColumn::Time => Self::joined_time(&gathered, &right_times)?,
				other => system_column(&gathered, other).cloned(),
			};
			if let Some(array) = array {
				columns.push((system_field(column, array.logical_null_count() > 0), array));
			}
		}
		batch(columns)
	}

	fn joined_time(left: &RecordBatch, right_times: &[Option<DateTime>]) -> Result<Option<ArrayRef>, ValueError> {
		let left_times = row_times(left)?;
		if left_times.is_empty() {
			return Ok(None);
		}
		Ok(Some(time_column(left_times.into_iter().enumerate().map(|(row, own)| {
			match (own, right_times.get(row).copied().flatten()) {
				(Some(own), Some(right)) => Some(own.max(right)),
				(own, right) => own.or(right),
			}
		}))))
	}
}

fn none_column(field: &Field, name: &str, count: usize) -> Result<(FieldRef, ArrayRef), ValueError> {
	let field_type = from_field(field)?;
	let Some(value_type) = field_type.value_type else {
		return Ok(none(name, count));
	};
	let mut builder = ColumnBuilder::with_capacity(value_type, count.min(1));
	if let Some(dictionary) = field_type.dictionary_id {
		builder.set_dictionary_id(dictionary);
	}
	if count > 0 {
		builder.push_value(Value::none());
	}
	let (field, array) = builder.finish(name);
	match count > 1 {
		true => Ok((field, new_null_array(array.data_type(), count))),
		false => Ok((field, array)),
	}
}

fn gather(columns: &RecordBatch, rows: &[usize]) -> Result<RecordBatch, ValueError> {
	let identity = rows.len() == columns.num_rows() && rows.iter().enumerate().all(|(index, &row)| index == row);
	match identity {
		true => Ok(columns.clone()),
		false => take_rows(columns, rows),
	}
}
