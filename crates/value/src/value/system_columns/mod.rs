// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	fmt::{self, Display, Formatter},
	slice,
	sync::{Arc, LazyLock},
};

use arrow_array::{
	Array, ArrayRef, FixedSizeBinaryArray, RecordBatch, RecordBatchOptions, TimestampNanosecondArray, UInt64Array,
};
use arrow_schema::{ArrowError, Field, FieldRef, Schema};

use crate::{
	error::ValueError,
	value::{
		column_view::ColumnView,
		container::{temporal_array::datetimes, wide_int_array::wides},
		datetime::DateTime,
		partition::Partition,
		row_number::RowNumber,
		value_type::{
			ValueType,
			field::{FieldType, field_error, is_sumtype_tag, to_field},
		},
	},
};

pub const SCALAR_SOURCE_NAME: &str = "reifydb.scalar_source_name";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemColumn {
	RowNumbers,
	Partitions,
	CreatedAt,
	UpdatedAt,
	Time,
	CommitVersion,
	Sequence,
}

impl SystemColumn {
	pub const ALL: [SystemColumn; 7] = [
		SystemColumn::RowNumbers,
		SystemColumn::Partitions,
		SystemColumn::CreatedAt,
		SystemColumn::UpdatedAt,
		SystemColumn::Time,
		SystemColumn::CommitVersion,
		SystemColumn::Sequence,
	];

	pub const fn name(self) -> &'static str {
		match self {
			SystemColumn::RowNumbers => "#rownum",
			SystemColumn::Partitions => "#partition",
			SystemColumn::CreatedAt => "#created_at",
			SystemColumn::UpdatedAt => "#updated_at",
			SystemColumn::Time => "#time",
			SystemColumn::CommitVersion => "#commit_version",
			SystemColumn::Sequence => "#sequence",
		}
	}

	pub const fn ty(self) -> ValueType {
		match self {
			SystemColumn::RowNumbers => ValueType::Uint64,
			SystemColumn::Partitions => ValueType::Uint128,
			SystemColumn::CreatedAt => ValueType::DateTime,
			SystemColumn::UpdatedAt => ValueType::DateTime,
			SystemColumn::Time => ValueType::DateTime,
			SystemColumn::CommitVersion => ValueType::Uint64,
			SystemColumn::Sequence => ValueType::Uint64,
		}
	}

	pub fn from_name(name: &str) -> Option<SystemColumn> {
		SystemColumn::ALL.into_iter().find(|column| column.name() == name)
	}

	fn rank(self) -> usize {
		SystemColumn::ALL.iter().position(|column| *column == self).expect("every system column is in ALL")
	}
}

static SYSTEM_FIELDS: LazyLock<[[FieldRef; 2]; 7]> = LazyLock::new(|| {
	SystemColumn::ALL.map(|column| {
		[false, true].map(|holds_nones| {
			let value_type = match holds_nones {
				true => ValueType::Option(Box::new(column.ty())),
				false => column.ty(),
			};
			Arc::new(to_field(
				column.name(),
				&FieldType {
					value_type: Some(value_type),
					..FieldType::default()
				},
			))
		})
	})
});

pub fn system_field(column: SystemColumn, holds_nones: bool) -> FieldRef {
	SYSTEM_FIELDS[column.rank()][usize::from(holds_nones)].clone()
}

impl Display for SystemColumn {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str(self.name())
	}
}

pub fn system_column(batch: &RecordBatch, column: SystemColumn) -> Option<&ArrayRef> {
	index_of(batch, column.name()).map(|index| batch.column(index))
}

pub fn row_numbers(batch: &RecordBatch) -> Result<&[RowNumber], ValueError> {
	let Some(array) = present::<UInt64Array>(batch, SystemColumn::RowNumbers)? else {
		return Ok(&[]);
	};
	let values: &[u64] = array.values();
	// SAFETY: RowNumber is repr(transparent) over u64 with no niche, so the cast keeps the bounds and lifetime.
	Ok(unsafe { slice::from_raw_parts(values.as_ptr().cast::<RowNumber>(), values.len()) })
}

pub fn sequences(batch: &RecordBatch) -> Result<&[u64], ValueError> {
	let Some(array) = present::<UInt64Array>(batch, SystemColumn::Sequence)? else {
		return Ok(&[]);
	};
	Ok(array.values())
}

pub fn partitions(batch: &RecordBatch) -> Result<Vec<Partition>, ValueError> {
	let Some(array) = present::<FixedSizeBinaryArray>(batch, SystemColumn::Partitions)? else {
		return Ok(Vec::new());
	};
	Ok(wides::<u128>(array).into_iter().map(Partition).collect())
}

pub fn created_at(batch: &RecordBatch) -> Result<&[DateTime], ValueError> {
	datetime_column(batch, SystemColumn::CreatedAt)
}

pub fn updated_at(batch: &RecordBatch) -> Result<&[DateTime], ValueError> {
	datetime_column(batch, SystemColumn::UpdatedAt)
}

pub fn time(batch: &RecordBatch) -> Result<&[DateTime], ValueError> {
	datetime_column(batch, SystemColumn::Time)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowTimes<'a> {
	values: &'a [DateTime],
	defined: Option<(&'a [u8], usize)>,
}

impl<'a> RowTimes<'a> {
	pub const EMPTY: Self = Self {
		values: &[],
		defined: None,
	};

	pub fn new(values: &'a [DateTime], defined: Option<(&'a [u8], usize)>) -> Self {
		Self {
			values,
			defined,
		}
	}

	pub fn len(&self) -> usize {
		self.values.len()
	}

	pub fn is_empty(&self) -> bool {
		self.values.is_empty()
	}

	pub fn get(&self, index: usize) -> Option<DateTime> {
		let value = *self.values.get(index)?;
		match self.defined {
			Some((bits, offset)) => {
				let bit = offset + index;
				bits.get(bit / 8).is_some_and(|byte| byte & (1 << (bit % 8)) != 0).then_some(value)
			}
			None => Some(value),
		}
	}

	pub fn iter(&self) -> impl Iterator<Item = Option<DateTime>> + '_ {
		(0..self.len()).map(|index| self.get(index))
	}

	pub fn values(&self) -> &'a [DateTime] {
		self.values
	}

	pub fn defined(&self) -> Option<(&'a [u8], usize)> {
		self.defined
	}
}

#[allow(clippy::disallowed_methods)]
pub fn row_times(batch: &RecordBatch) -> Result<RowTimes<'_>, ValueError> {
	let Some(array) = system_column(batch, SystemColumn::Time) else {
		return Ok(RowTimes::EMPTY);
	};
	let array = array.as_any().downcast_ref::<TimestampNanosecondArray>().ok_or_else(|| {
		field_error(format!(
			"system column {} holds arrow type {}",
			SystemColumn::Time.name(),
			array.data_type()
		))
	})?;
	Ok(RowTimes::new(datetimes(array), array.nulls().map(|nulls| (nulls.validity(), nulls.offset()))))
}

pub fn require_row_numbers(batch: &RecordBatch) -> Result<&[RowNumber], ValueError> {
	require(batch, SystemColumn::RowNumbers)?;
	row_numbers(batch)
}

pub fn require_created_at(batch: &RecordBatch) -> Result<&[DateTime], ValueError> {
	require(batch, SystemColumn::CreatedAt)?;
	created_at(batch)
}

pub fn require_updated_at(batch: &RecordBatch) -> Result<&[DateTime], ValueError> {
	require(batch, SystemColumn::UpdatedAt)?;
	updated_at(batch)
}

pub fn require_time(batch: &RecordBatch) -> Result<&[DateTime], ValueError> {
	require(batch, SystemColumn::Time)?;
	time(batch)
}

pub fn commit_versions(batch: &RecordBatch) -> Result<&[u64], ValueError> {
	match present::<UInt64Array>(batch, SystemColumn::CommitVersion)? {
		Some(array) => Ok(array.values()),
		None => Ok(&[]),
	}
}

pub fn with_system_column(
	batch: RecordBatch,
	column: SystemColumn,
	array: ArrayRef,
) -> Result<RecordBatch, ValueError> {
	stamp_system_columns(batch, vec![(column, array)])
}

pub fn stamp_system_columns(
	batch: RecordBatch,
	stamps: Vec<(SystemColumn, ArrayRef)>,
) -> Result<RecordBatch, ValueError> {
	let schema = batch.schema();
	let fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
	stamped(schema.metadata().clone(), fields, batch.columns().to_vec(), batch.num_rows(), stamps)
}

pub fn restamp_row_numbers(
	batch: &RecordBatch,
	keep: &[SystemColumn],
	row_numbers: ArrayRef,
) -> Result<RecordBatch, ValueError> {
	let schema = batch.schema_ref();
	let (fields, columns): (Vec<FieldRef>, Vec<ArrayRef>) = schema
		.fields()
		.iter()
		.zip(batch.columns())
		.filter(|(field, _)| SystemColumn::from_name(field.name()).is_none_or(|column| keep.contains(&column)))
		.map(|(field, array)| (field.clone(), array.clone()))
		.unzip();
	stamped(
		schema.metadata().clone(),
		fields,
		columns,
		batch.num_rows(),
		vec![(SystemColumn::RowNumbers, row_numbers)],
	)
}

fn stamped(
	metadata: HashMap<String, String>,
	mut fields: Vec<FieldRef>,
	mut columns: Vec<ArrayRef>,
	num_rows: usize,
	stamps: Vec<(SystemColumn, ArrayRef)>,
) -> Result<RecordBatch, ValueError> {
	let mut row_count = num_rows;
	for (column, array) in stamps {
		let field = system_field(column, array.logical_null_count() > 0);
		if fields.is_empty() && row_count == 0 {
			row_count = array.len();
		}
		match fields.iter().position(|other| other.name() == column.name()) {
			Some(index) => {
				fields[index] = field;
				columns[index] = array;
			}
			None => {
				let index = fields
					.iter()
					.position(|other| {
						SystemColumn::from_name(other.name())
							.is_some_and(|other| other.rank() > column.rank())
					})
					.unwrap_or(fields.len());
				fields.insert(index, field);
				columns.insert(index, array);
			}
		}
	}
	RecordBatch::try_new_with_options(
		Arc::new(Schema::new_with_metadata(fields, metadata)),
		columns,
		&RecordBatchOptions::new().with_row_count(Some(row_count)),
	)
	.map_err(arrow_error)
}

pub fn keep_system_columns(batch: &RecordBatch, keep: &[SystemColumn]) -> Result<RecordBatch, ValueError> {
	let indices: Vec<usize> = batch
		.schema_ref()
		.fields()
		.iter()
		.enumerate()
		.filter(|(_, field)| SystemColumn::from_name(field.name()).is_none_or(|column| keep.contains(&column)))
		.map(|(index, _)| index)
		.collect();
	batch.project(&indices).map_err(arrow_error)
}

pub fn scalar_source_name(field: &Field) -> Option<&str> {
	field.metadata().get(SCALAR_SOURCE_NAME).map(String::as_str)
}

pub fn is_system_field(field: &Field) -> bool {
	field.name().starts_with('#')
}

pub fn user_columns(batch: &RecordBatch) -> impl Iterator<Item = (&FieldRef, &ArrayRef)> {
	batch.schema_ref().fields().iter().zip(batch.columns()).filter(|(field, _)| !is_system_field(field))
}

pub fn column_view<'a>(batch: &'a RecordBatch, name: &str) -> Result<Option<ColumnView<'a>>, ValueError> {
	match index_of(batch, name) {
		Some(index) => ColumnView::try_from((batch.column(index), batch.schema_ref().field(index))).map(Some),
		None => Ok(None),
	}
}

pub fn resolve_column(batch: &RecordBatch, name: &str) -> Option<usize> {
	let bare = name.strip_prefix('#').unwrap_or(name);
	SystemColumn::ALL
		.into_iter()
		.find(|column| &column.name()[1..] == bare)
		.and_then(|column| index_of(batch, column.name()))
		.or_else(|| index_of(batch, name))
		.or_else(|| sumtype_tag_index(batch, name))
}

pub fn sumtype_tag_index(batch: &RecordBatch, name: &str) -> Option<usize> {
	let tag = format!("{name}_tag");
	batch.schema_ref().fields().iter().position(|field| field.name() == &tag && is_sumtype_tag(field))
}

pub fn check_user_columns(batch: &RecordBatch) -> Result<(), ValueError> {
	if batch.num_rows() > 0 && batch.num_columns() == 0 {
		return Err(field_error(format!("a batch of {} rows has no columns", batch.num_rows())));
	}
	Ok(())
}

fn index_of(batch: &RecordBatch, name: &str) -> Option<usize> {
	batch.schema_ref().fields().iter().position(|field| field.name() == name)
}

fn present<T: 'static>(batch: &RecordBatch, column: SystemColumn) -> Result<Option<&T>, ValueError> {
	let Some(array) = system_column(batch, column) else {
		return Ok(None);
	};
	if array.logical_null_count() > 0 {
		return Err(field_error(format!(
			"system column {} holds {} none rows",
			column.name(),
			array.logical_null_count()
		)));
	}
	array.as_any().downcast_ref::<T>().map(Some).ok_or_else(|| {
		field_error(format!("system column {} holds arrow type {}", column.name(), array.data_type()))
	})
}

fn require(batch: &RecordBatch, column: SystemColumn) -> Result<(), ValueError> {
	match system_column(batch, column) {
		Some(_) => Ok(()),
		None => Err(field_error(format!("system column {} is missing", column.name()))),
	}
}

fn datetime_column(batch: &RecordBatch, column: SystemColumn) -> Result<&[DateTime], ValueError> {
	match present::<TimestampNanosecondArray>(batch, column)? {
		Some(array) => Ok(datetimes(array)),
		None => Ok(&[]),
	}
}

fn arrow_error(error: ArrowError) -> ValueError {
	field_error(error.to_string())
}

#[cfg(test)]
mod tests;
