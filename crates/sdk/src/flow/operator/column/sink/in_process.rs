// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use reifydb_codec::{
	row::view::{Row, RowBase},
	tag::ValueKind,
};
use reifydb_value::value::{
	Value,
	blob::Blob,
	constraint::{precision::Precision, scale::Scale},
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::DictionaryEntryId,
	duration::Duration,
	row_number::RowNumber,
	system_columns::SystemColumn,
	time::Time,
	value_type::{ValueType, interned::TypeRef},
};

use crate::{
	common::family::family_params_default,
	error::SdkError,
	flow::operator::{
		column::{
			operator::OperatorColumn,
			sink::{
				ColumnWriter, NoneOnNan, RowSink, column_mismatch, emitted_types, pass_after_push,
				pass_kind, passed_column,
			},
		},
		context::check_emit_count,
		view::{ColumnCursor, ColumnsView, CursorValue},
	},
};

pub const EMIT_SYSTEM_COLUMNS: [SystemColumn; 4] =
	[SystemColumn::RowNumbers, SystemColumn::CreatedAt, SystemColumn::UpdatedAt, SystemColumn::Time];

pub struct InProcessRowSink {
	columns: &'static [(&'static str, ValueKind, bool)],
	types: Vec<ValueType>,
	cols: Vec<Vec<Value>>,
	passed: Vec<bool>,
}

impl InProcessRowSink {
	pub fn new(
		columns: &'static [(&'static str, ValueKind, bool)],
		declared: &[OperatorColumn],
		row_capacity: usize,
	) -> Result<Self, SdkError> {
		let types = emitted_types(columns, declared)?;
		Ok(Self {
			columns,
			types,
			cols: columns.iter().map(|_| Vec::with_capacity(row_capacity)).collect(),
			passed: vec![false; columns.len()],
		})
	}

	pub fn finish(self, row_numbers: Vec<RowNumber>, times: &[DateTime]) -> Result<Vec<Row>, SdkError> {
		check_emit_count(self.cols.first().map_or(0, Vec::len), row_numbers.len())?;
		check_emit_count(row_numbers.len(), times.len())?;
		for (col, cells) in self.cols.iter().enumerate() {
			if cells.len() != row_numbers.len() {
				return Err(SdkError::InvalidInput(format!(
					"column {} holds {} cells in an emit of {} rows",
					self.columns[col].0,
					cells.len(),
					row_numbers.len()
				)));
			}
		}
		let mut cols: Vec<_> = self.cols.into_iter().map(Vec::into_iter).collect();
		Ok(row_numbers
			.into_iter()
			.zip(times)
			.map(|(row_number, time)| {
				let mut values: Vec<Value> = cols.iter_mut().filter_map(Iterator::next).collect();
				values.extend(EMIT_SYSTEM_COLUMNS.iter().map(|column| match column {
					SystemColumn::RowNumbers => Value::Uint64(row_number.0),
					SystemColumn::Time => Value::DateTime(*time),
					column => Value::none_of(column.ty()),
				}));
				Row::new(Vec::<RowBase>::new().into(), values.into())
			})
			.collect())
	}

	#[inline]
	fn open(&self, col: usize) -> Result<(), SdkError> {
		match self.passed.get(col) {
			Some(true) => Err(passed_column(col)),
			Some(false) => Ok(()),
			None => Err(SdkError::InvalidInput(format!(
				"column {col} is out of range for a row of {} columns",
				self.columns.len()
			))),
		}
	}

	#[inline]
	fn cell<T: ?Sized, F: Fn(&T) -> Value>(
		&mut self,
		col: usize,
		kind: ValueKind,
		cell: &str,
		value: F,
	) -> Result<Cell<'_, T, F>, SdkError> {
		self.open(col)?;
		let declared = self.columns[col].1;
		if declared != kind {
			return Err(column_mismatch(col, declared, cell));
		}
		let (column, _, optional) = self.columns[col];
		Ok(Cell {
			cells: &mut self.cols[col],
			none: self.types[col],
			column,
			optional,
			value,
			_t: PhantomData,
		})
	}

	fn decoded(&self, col: usize) -> Result<TypeRef, SdkError> {
		match self.types.get(col) {
			Some(ValueType::DictionaryId(decoded)) => Ok(*decoded),
			other => Err(SdkError::InvalidInput(format!(
				"column {col} is {other:?}, not a dictionary id column"
			))),
		}
	}

	fn copy<'c, T: CursorValue<'c> + 'c>(
		&mut self,
		col: usize,
		input: &'c impl ColumnsView,
		name: &str,
		mask: &[bool],
		value: impl Fn(T) -> Value,
	) -> Result<(), SdkError> {
		let cursor = input.column::<T>(name)?.ok_or_else(|| {
			SdkError::InvalidInput(format!("pass through of {name}, which the input does not carry"))
		})?;
		let none = self.types[col].clone();
		let (column, _, optional) = self.columns[col];
		for row in (0..mask.len()).filter(|&row| mask[row]) {
			let cell = match cursor.get(row)? {
				Some(cell) => value(cell),
				None => Value::none_of(none.clone()),
			};
			check_optional(column, optional, &cell)?;
			self.cols[col].push(cell);
		}
		Ok(())
	}
}

struct Cell<'s, T: ?Sized, F> {
	cells: &'s mut Vec<Value>,
	none: ValueType,
	column: &'static str,
	optional: bool,
	value: F,
	_t: PhantomData<fn(&T)>,
}

impl<T: ?Sized, F: Fn(&T) -> Value> ColumnWriter<T> for Cell<'_, T, F> {
	#[inline]
	fn push(&mut self, value: &T) -> Result<(), SdkError> {
		let cell = (self.value)(value);
		check_optional(self.column, self.optional, &cell)?;
		self.cells.push(cell);
		Ok(())
	}

	#[inline]
	fn push_none(&mut self) -> Result<(), SdkError> {
		let cell = Value::none_of(self.none);
		check_optional(self.column, self.optional, &cell)?;
		self.cells.push(cell);
		Ok(())
	}
}

#[inline]
fn check_optional(column: &str, optional: bool, cell: &Value) -> Result<(), SdkError> {
	if !optional && matches!(cell, Value::None { .. }) {
		return Err(SdkError::InvalidInput(format!("column {column} is not optional and cannot hold none")));
	}
	Ok(())
}

struct Fitted<'s, F> {
	cell: Cell<'s, Decimal, F>,
	col: usize,
	precision: Precision,
	scale: Scale,
}

impl<F: Fn(&Decimal) -> Value> ColumnWriter<Decimal> for Fitted<'_, F> {
	#[inline]
	fn push(&mut self, value: &Decimal) -> Result<(), SdkError> {
		let fitted = value.fits(self.precision.value(), self.scale.value()).ok_or_else(|| {
			SdkError::InvalidInput(format!(
				"{value} does not fit native sink column {} of precision {} and scale {}",
				self.col,
				self.precision.value(),
				self.scale.value()
			))
		})?;
		self.cell.push(&fitted)
	}

	#[inline]
	fn push_none(&mut self) -> Result<(), SdkError> {
		self.cell.push_none()
	}
}

fn decimal_params() -> Result<(Precision, Scale), SdkError> {
	family_params_default(ValueKind::Decimal)
		.ok_or_else(|| SdkError::Other("decimal has no default precision and scale".to_string()))
}

impl RowSink for InProcessRowSink {
	fn u8_column(&mut self, col: usize) -> Result<impl ColumnWriter<u8> + '_, SdkError> {
		self.cell::<u8, _>(col, ValueKind::Uint8, "u8", |v| Value::Uint8(*v))
	}
	fn u16_column(&mut self, col: usize) -> Result<impl ColumnWriter<u16> + '_, SdkError> {
		self.cell::<u16, _>(col, ValueKind::Uint16, "u16", |v| Value::Uint16(*v))
	}
	fn u32_column(&mut self, col: usize) -> Result<impl ColumnWriter<u32> + '_, SdkError> {
		self.cell::<u32, _>(col, ValueKind::Uint32, "u32", |v| Value::Uint32(*v))
	}
	fn u64_column(&mut self, col: usize) -> Result<impl ColumnWriter<u64> + '_, SdkError> {
		self.cell::<u64, _>(col, ValueKind::Uint64, "u64", |v| Value::Uint64(*v))
	}
	fn u128_column(&mut self, col: usize) -> Result<impl ColumnWriter<u128> + '_, SdkError> {
		self.cell::<u128, _>(col, ValueKind::Uint128, "u128", |v| Value::Uint128(*v))
	}
	fn i8_column(&mut self, col: usize) -> Result<impl ColumnWriter<i8> + '_, SdkError> {
		self.cell::<i8, _>(col, ValueKind::Int8, "i8", |v| Value::Int8(*v))
	}
	fn i16_column(&mut self, col: usize) -> Result<impl ColumnWriter<i16> + '_, SdkError> {
		self.cell::<i16, _>(col, ValueKind::Int16, "i16", |v| Value::Int16(*v))
	}
	fn i32_column(&mut self, col: usize) -> Result<impl ColumnWriter<i32> + '_, SdkError> {
		self.cell::<i32, _>(col, ValueKind::Int32, "i32", |v| Value::Int32(*v))
	}
	fn i64_column(&mut self, col: usize) -> Result<impl ColumnWriter<i64> + '_, SdkError> {
		self.cell::<i64, _>(col, ValueKind::Int64, "i64", |v| Value::Int64(*v))
	}
	fn i128_column(&mut self, col: usize) -> Result<impl ColumnWriter<i128> + '_, SdkError> {
		self.cell::<i128, _>(col, ValueKind::Int128, "i128", |v| Value::Int128(*v))
	}
	fn f32_column(&mut self, col: usize) -> Result<impl ColumnWriter<f32> + '_, SdkError> {
		Ok(NoneOnNan(self.cell::<f32, _>(col, ValueKind::Float32, "f32", |v| Value::float32(*v))?))
	}
	fn f64_column(&mut self, col: usize) -> Result<impl ColumnWriter<f64> + '_, SdkError> {
		Ok(NoneOnNan(self.cell::<f64, _>(col, ValueKind::Float64, "f64", |v| Value::float64(*v))?))
	}
	fn date_column(&mut self, col: usize) -> Result<impl ColumnWriter<Date> + '_, SdkError> {
		self.cell::<Date, _>(col, ValueKind::Date, "date", |v| Value::Date(*v))
	}
	fn datetime_column(&mut self, col: usize) -> Result<impl ColumnWriter<DateTime> + '_, SdkError> {
		self.cell::<DateTime, _>(col, ValueKind::DateTime, "datetime", |v| Value::DateTime(*v))
	}
	fn time_column(&mut self, col: usize) -> Result<impl ColumnWriter<Time> + '_, SdkError> {
		self.cell::<Time, _>(col, ValueKind::Time, "time", |v| Value::Time(*v))
	}
	fn duration_column(&mut self, col: usize) -> Result<impl ColumnWriter<Duration> + '_, SdkError> {
		self.cell::<Duration, _>(col, ValueKind::Duration, "duration", |v| Value::Duration(*v))
	}
	fn bool_column(&mut self, col: usize) -> Result<impl ColumnWriter<bool> + '_, SdkError> {
		self.cell::<bool, _>(col, ValueKind::Bool, "bool", |v| Value::Bool(*v))
	}
	fn utf8_column(&mut self, col: usize) -> Result<impl ColumnWriter<str> + '_, SdkError> {
		self.cell::<str, _>(col, ValueKind::Utf8, "utf8", |v: &str| Value::Utf8(v.to_string()))
	}
	fn blob_column(&mut self, col: usize) -> Result<impl ColumnWriter<[u8]> + '_, SdkError> {
		self.cell::<[u8], _>(col, ValueKind::Blob, "blob", |v: &[u8]| Value::Blob(Blob::new(v.to_vec())))
	}
	fn decimal_column(&mut self, col: usize) -> Result<impl ColumnWriter<Decimal> + '_, SdkError> {
		let (precision, scale) = decimal_params()?;
		Ok(Fitted {
			cell: self.cell::<Decimal, _>(col, ValueKind::Decimal, "decimal", |v| {
				Value::Decimal(v.clone())
			})?,
			col,
			precision,
			scale,
		})
	}
	fn dictionary_id_column(&mut self, col: usize) -> Result<impl ColumnWriter<DictionaryEntryId> + '_, SdkError> {
		let decoded = self.decoded(col)?;
		self.cell::<DictionaryEntryId, _>(col, ValueKind::DictionaryId, "dictionary id", move |id| {
			id.to_value(decoded)
		})
	}

	#[inline]
	fn push_none(&mut self, col: usize) -> Result<(), SdkError> {
		self.open(col)?;
		let cell = Value::none_of(self.types[col].clone());
		check_optional(self.columns[col].0, self.columns[col].2, &cell)?;
		self.cols[col].push(cell);
		Ok(())
	}

	fn pass_through(
		&mut self,
		col: usize,
		input: &impl ColumnsView,
		name: &str,
		mask: &[bool],
	) -> Result<(), SdkError> {
		self.open(col)?;
		if !self.cols[col].is_empty() {
			return Err(pass_after_push(col));
		}
		let rows = input.row_count();
		if mask.len() != rows {
			return Err(SdkError::InvalidInput(format!(
				"pass through of {name} has a mask of {} for {rows} rows",
				mask.len()
			)));
		}
		pass_kind(col, self.columns[col].1, input, name)?;
		match self.columns[col].1 {
			ValueKind::Uint8 => self.copy::<u8>(col, input, name, mask, Value::Uint8)?,
			ValueKind::Uint16 => self.copy::<u16>(col, input, name, mask, Value::Uint16)?,
			ValueKind::Uint32 => self.copy::<u32>(col, input, name, mask, Value::Uint32)?,
			ValueKind::Uint64 => self.copy::<u64>(col, input, name, mask, Value::Uint64)?,
			ValueKind::Uint128 => self.copy::<u128>(col, input, name, mask, Value::Uint128)?,
			ValueKind::Int8 => self.copy::<i8>(col, input, name, mask, Value::Int8)?,
			ValueKind::Int16 => self.copy::<i16>(col, input, name, mask, Value::Int16)?,
			ValueKind::Int32 => self.copy::<i32>(col, input, name, mask, Value::Int32)?,
			ValueKind::Int64 => self.copy::<i64>(col, input, name, mask, Value::Int64)?,
			ValueKind::Int128 => self.copy::<i128>(col, input, name, mask, Value::Int128)?,
			ValueKind::Float32 => self.copy::<f32>(col, input, name, mask, |v| Value::float32(v))?,
			ValueKind::Float64 => self.copy::<f64>(col, input, name, mask, |v| Value::float64(v))?,
			ValueKind::Bool => self.copy::<bool>(col, input, name, mask, Value::Bool)?,
			ValueKind::Date => self.copy::<Date>(col, input, name, mask, Value::Date)?,
			ValueKind::DateTime => self.copy::<DateTime>(col, input, name, mask, Value::DateTime)?,
			ValueKind::Time => self.copy::<Time>(col, input, name, mask, Value::Time)?,
			ValueKind::Duration => self.copy::<Duration>(col, input, name, mask, Value::Duration)?,
			ValueKind::DictionaryId => {
				let decoded = self.decoded(col)?;
				self.copy::<DictionaryEntryId>(col, input, name, mask, |id| id.to_value(decoded))?
			}
			ValueKind::Utf8 => {
				self.copy::<&str>(col, input, name, mask, |text| Value::Utf8(text.to_string()))?
			}
			ValueKind::Blob => self.copy::<&[u8]>(col, input, name, mask, |bytes| {
				Value::Blob(Blob::new(bytes.to_vec()))
			})?,
			ValueKind::Decimal => self.copy::<Decimal>(col, input, name, mask, Value::Decimal)?,
			kind => return Err(column_mismatch(col, kind, "a passed-through cell")),
		}
		self.passed[col] = true;
		Ok(())
	}
}
