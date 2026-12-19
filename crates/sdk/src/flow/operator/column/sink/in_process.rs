// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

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
				ColumnWriter, RowSink, column_mismatch, emitted_types, pass_after_push, pass_kind,
				passed_column, value::SinkValue,
			},
		},
		context::check::check_emit_count,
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
	fn writer<T: ?Sized + SinkValue>(
		&mut self,
		col: usize,
		kind: ValueKind,
		cell: &str,
		fit: T::Fit,
	) -> Result<InProcessColumnWriter<'_, T>, SdkError> {
		self.open(col)?;
		let declared = self.columns[col].1;
		if declared != kind {
			return Err(column_mismatch(col, declared, cell));
		}
		let (column, _, optional) = self.columns[col];
		Ok(InProcessColumnWriter {
			cells: &mut self.cols[col],
			none: self.types[col],
			column,
			optional,
			col,
			fit,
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

pub struct InProcessColumnWriter<'s, T: ?Sized + SinkValue> {
	cells: &'s mut Vec<Value>,
	none: ValueType,
	column: &'static str,
	optional: bool,
	col: usize,
	fit: T::Fit,
}

impl<T: ?Sized + SinkValue> ColumnWriter<T> for InProcessColumnWriter<'_, T> {
	#[inline]
	fn push(&mut self, value: &T) -> Result<(), SdkError> {
		if value.writes_none() {
			return self.push_none();
		}
		let cell = value.build_value(self.fit, self.col)?;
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

fn decimal_params() -> Result<(Precision, Scale), SdkError> {
	family_params_default(ValueKind::Decimal)
		.ok_or_else(|| SdkError::Other("decimal has no default precision and scale".to_string()))
}

impl RowSink for InProcessRowSink {
	type Writer<'a, T>
		= InProcessColumnWriter<'a, T>
	where
		Self: 'a,
		T: ?Sized + SinkValue + 'a;

	fn u8_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, u8>, SdkError> {
		self.writer::<u8>(col, ValueKind::Uint8, "u8", ())
	}
	fn u16_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, u16>, SdkError> {
		self.writer::<u16>(col, ValueKind::Uint16, "u16", ())
	}
	fn u32_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, u32>, SdkError> {
		self.writer::<u32>(col, ValueKind::Uint32, "u32", ())
	}
	fn u64_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, u64>, SdkError> {
		self.writer::<u64>(col, ValueKind::Uint64, "u64", ())
	}
	fn u128_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, u128>, SdkError> {
		self.writer::<u128>(col, ValueKind::Uint128, "u128", ())
	}
	fn i8_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, i8>, SdkError> {
		self.writer::<i8>(col, ValueKind::Int8, "i8", ())
	}
	fn i16_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, i16>, SdkError> {
		self.writer::<i16>(col, ValueKind::Int16, "i16", ())
	}
	fn i32_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, i32>, SdkError> {
		self.writer::<i32>(col, ValueKind::Int32, "i32", ())
	}
	fn i64_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, i64>, SdkError> {
		self.writer::<i64>(col, ValueKind::Int64, "i64", ())
	}
	fn i128_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, i128>, SdkError> {
		self.writer::<i128>(col, ValueKind::Int128, "i128", ())
	}
	fn f32_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, f32>, SdkError> {
		self.writer::<f32>(col, ValueKind::Float32, "f32", ())
	}
	fn f64_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, f64>, SdkError> {
		self.writer::<f64>(col, ValueKind::Float64, "f64", ())
	}
	fn date_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, Date>, SdkError> {
		self.writer::<Date>(col, ValueKind::Date, "date", ())
	}
	fn datetime_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, DateTime>, SdkError> {
		self.writer::<DateTime>(col, ValueKind::DateTime, "datetime", ())
	}
	fn time_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, Time>, SdkError> {
		self.writer::<Time>(col, ValueKind::Time, "time", ())
	}
	fn duration_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, Duration>, SdkError> {
		self.writer::<Duration>(col, ValueKind::Duration, "duration", ())
	}
	fn bool_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, bool>, SdkError> {
		self.writer::<bool>(col, ValueKind::Bool, "bool", ())
	}
	fn utf8_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, str>, SdkError> {
		self.writer::<str>(col, ValueKind::Utf8, "utf8", ())
	}
	fn blob_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, [u8]>, SdkError> {
		self.writer::<[u8]>(col, ValueKind::Blob, "blob", ())
	}
	fn decimal_column(&mut self, col: usize) -> Result<InProcessColumnWriter<'_, Decimal>, SdkError> {
		let fit = decimal_params()?;
		self.writer::<Decimal>(col, ValueKind::Decimal, "decimal", fit)
	}
	fn dictionary_id_column(
		&mut self,
		col: usize,
	) -> Result<InProcessColumnWriter<'_, DictionaryEntryId>, SdkError> {
		let decoded = self.decoded(col)?;
		self.writer::<DictionaryEntryId>(col, ValueKind::DictionaryId, "dictionary id", decoded)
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
