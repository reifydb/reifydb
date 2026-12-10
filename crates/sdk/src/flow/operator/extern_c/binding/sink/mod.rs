// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{marker::PhantomData, mem::discriminant};

use reifydb_codec::{
	row::{
		operator::{EncodedOperatorRow, EncodedOperatorRowBuilder},
		shape::RowShape,
	},
	tag::ValueKind,
};
use reifydb_value::value::{
	date::Date, datetime::DateTime, decimal::Decimal, dictionary::DictionaryEntryId, duration::Duration, time::Time,
};

use crate::{
	error::SdkError,
	flow::operator::{
		column::{
			row::Row,
			sink::{
				ColumnWriter, NoneOnNan, RowSink, column_mismatch, column_type, pass_after_push,
				pass_kind, passed_column,
			},
		},
		view::{ColumnCursor, ColumnsView, CursorValue},
	},
};

pub struct ExternCRowSink {
	shape: RowShape,
	columns: &'static [(&'static str, ValueKind, bool)],
	rows: Vec<EncodedOperatorRowBuilder>,
	counts: Vec<usize>,
	passed: Vec<bool>,
	row_capacity: usize,
}

impl ExternCRowSink {
	pub(crate) fn new<R: Row>(shape: RowShape, row_capacity: usize) -> Result<Self, SdkError> {
		check_columns(&shape, R::COLUMNS)?;
		Ok(Self {
			shape,
			columns: R::COLUMNS,
			rows: Vec::with_capacity(row_capacity),
			counts: vec![0; R::COLUMNS.len()],
			passed: vec![false; R::COLUMNS.len()],
			row_capacity,
		})
	}

	#[inline]
	pub fn capacity(&self) -> usize {
		self.row_capacity
	}

	pub(crate) fn finish(self) -> Result<Vec<EncodedOperatorRow>, SdkError> {
		let rows = self.rows.len();
		for (col, &count) in self.counts.iter().enumerate() {
			if count != rows {
				return Err(SdkError::InvalidInput(format!(
					"column {} holds {count} cells in an emit of {rows} rows",
					self.columns[col].0
				)));
			}
		}
		Ok(self.rows.into_iter().map(EncodedOperatorRowBuilder::freeze).collect())
	}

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

	fn writer<T: ?Sized>(
		&mut self,
		col: usize,
		kind: ValueKind,
		cell: &str,
	) -> Result<FieldWriter<'_, T>, SdkError> {
		self.open(col)?;
		if self.columns[col].1 != kind {
			return Err(column_mismatch(col, self.columns[col].1, cell));
		}
		Ok(FieldWriter {
			sink: self,
			col,
			_value: PhantomData,
		})
	}

	fn cell(&mut self, col: usize) -> (&RowShape, &mut EncodedOperatorRowBuilder) {
		let row = self.counts[col];
		while self.rows.len() <= row {
			self.rows.push(self.shape.allocate_operator());
		}
		self.counts[col] += 1;
		(&self.shape, &mut self.rows[row])
	}

	fn copy<'c, T: CursorValue<'c> + 'c>(
		&mut self,
		col: usize,
		input: &'c impl ColumnsView,
		name: &str,
		mask: &[bool],
		mut push: impl FnMut(&mut Self, usize, Option<T>) -> Result<(), SdkError>,
	) -> Result<(), SdkError> {
		let cursor = input.column::<T>(name)?.ok_or_else(|| {
			SdkError::InvalidInput(format!("pass through of {name}, which the input does not carry"))
		})?;
		for row in (0..mask.len()).filter(|&row| mask[row]) {
			push(self, col, cursor.get(row)?)?;
		}
		Ok(())
	}
}

fn check_columns(shape: &RowShape, columns: &[(&str, ValueKind, bool)]) -> Result<(), SdkError> {
	let fields = shape.fields();
	if fields.len() != columns.len() {
		return Err(SdkError::InvalidInput(format!(
			"emit row has {} columns, the operator output declares {}",
			columns.len(),
			fields.len()
		)));
	}
	for ((name, kind, _), field) in columns.iter().zip(fields) {
		let declared = field.constraint.get_type().inner_type().clone();
		if *name != field.name || discriminant(&column_type(*kind)?) != discriminant(&declared) {
			return Err(SdkError::InvalidInput(format!(
				"emit column {name} of {kind:?} does not match output field {} of {declared}",
				field.name
			)));
		}
	}
	Ok(())
}

pub(crate) trait FieldCell {
	fn check(_shape: &RowShape, _index: usize, _value: &Self) -> Result<(), SdkError> {
		Ok(())
	}

	fn set(shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize, value: &Self);
}

macro_rules! fixed_cell {
	($($t:ty),*) => {$(
		impl FieldCell for $t {
			fn set(shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize, value: &Self) {
				shape.set::<$t>(row, index, *value);
			}
		}
	)*};
}

fixed_cell!(u8, u16, u32, u64, u128, i8, i16, i32, i64, i128, f32, f64, bool, Date, DateTime, Time, Duration);

impl FieldCell for str {
	fn set(shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize, value: &Self) {
		shape.set_utf8(row, index, value);
	}
}

impl FieldCell for [u8] {
	fn set(shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize, value: &Self) {
		shape.set_blob_from_slice(row, index, value);
	}
}

impl FieldCell for Decimal {
	fn check(shape: &RowShape, index: usize, value: &Self) -> Result<(), SdkError> {
		if shape.decimal_fits(index, value) {
			return Ok(());
		}
		Err(SdkError::InvalidInput(format!(
			"decimal {value} does not fit output field {} of {}",
			shape.fields()[index].name,
			shape.fields()[index].constraint.get_type()
		)))
	}

	fn set(shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize, value: &Self) {
		shape.set_decimal(row, index, value);
	}
}

impl FieldCell for DictionaryEntryId {
	fn set(shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize, value: &Self) {
		shape.set_dictionary_id(row, index, value);
	}
}

pub(crate) struct FieldWriter<'s, T: ?Sized> {
	sink: &'s mut ExternCRowSink,
	col: usize,
	_value: PhantomData<fn(&T)>,
}

impl<T: FieldCell + ?Sized> ColumnWriter<T> for FieldWriter<'_, T> {
	#[inline]
	fn push(&mut self, value: &T) -> Result<(), SdkError> {
		T::check(&self.sink.shape, self.col, value)?;
		let (shape, row) = self.sink.cell(self.col);
		T::set(shape, row, self.col, value);
		Ok(())
	}

	#[inline]
	fn push_none(&mut self) -> Result<(), SdkError> {
		let (shape, row) = self.sink.cell(self.col);
		shape.set_none(row, self.col);
		Ok(())
	}
}

fn push_cell<T: FieldCell + ?Sized>(sink: &mut ExternCRowSink, col: usize, value: Option<&T>) -> Result<(), SdkError> {
	if let Some(value) = value {
		T::check(&sink.shape, col, value)?;
	}
	let (shape, row) = sink.cell(col);
	match value {
		Some(value) => T::set(shape, row, col, value),
		None => shape.set_none(row, col),
	}
	Ok(())
}

impl RowSink for ExternCRowSink {
	#[inline]
	fn u8_column(&mut self, col: usize) -> Result<impl ColumnWriter<u8> + '_, SdkError> {
		self.writer::<u8>(col, ValueKind::Uint8, "u8")
	}

	#[inline]
	fn u16_column(&mut self, col: usize) -> Result<impl ColumnWriter<u16> + '_, SdkError> {
		self.writer::<u16>(col, ValueKind::Uint16, "u16")
	}

	#[inline]
	fn u32_column(&mut self, col: usize) -> Result<impl ColumnWriter<u32> + '_, SdkError> {
		self.writer::<u32>(col, ValueKind::Uint32, "u32")
	}

	#[inline]
	fn u64_column(&mut self, col: usize) -> Result<impl ColumnWriter<u64> + '_, SdkError> {
		self.writer::<u64>(col, ValueKind::Uint64, "u64")
	}

	#[inline]
	fn u128_column(&mut self, col: usize) -> Result<impl ColumnWriter<u128> + '_, SdkError> {
		self.writer::<u128>(col, ValueKind::Uint128, "u128")
	}

	#[inline]
	fn i8_column(&mut self, col: usize) -> Result<impl ColumnWriter<i8> + '_, SdkError> {
		self.writer::<i8>(col, ValueKind::Int8, "i8")
	}

	#[inline]
	fn i16_column(&mut self, col: usize) -> Result<impl ColumnWriter<i16> + '_, SdkError> {
		self.writer::<i16>(col, ValueKind::Int16, "i16")
	}

	#[inline]
	fn i32_column(&mut self, col: usize) -> Result<impl ColumnWriter<i32> + '_, SdkError> {
		self.writer::<i32>(col, ValueKind::Int32, "i32")
	}

	#[inline]
	fn i64_column(&mut self, col: usize) -> Result<impl ColumnWriter<i64> + '_, SdkError> {
		self.writer::<i64>(col, ValueKind::Int64, "i64")
	}

	#[inline]
	fn i128_column(&mut self, col: usize) -> Result<impl ColumnWriter<i128> + '_, SdkError> {
		self.writer::<i128>(col, ValueKind::Int128, "i128")
	}

	#[inline]
	fn f32_column(&mut self, col: usize) -> Result<impl ColumnWriter<f32> + '_, SdkError> {
		Ok(NoneOnNan(self.writer::<f32>(col, ValueKind::Float32, "f32")?))
	}

	#[inline]
	fn f64_column(&mut self, col: usize) -> Result<impl ColumnWriter<f64> + '_, SdkError> {
		Ok(NoneOnNan(self.writer::<f64>(col, ValueKind::Float64, "f64")?))
	}

	#[inline]
	fn date_column(&mut self, col: usize) -> Result<impl ColumnWriter<Date> + '_, SdkError> {
		self.writer::<Date>(col, ValueKind::Date, "date")
	}

	#[inline]
	fn datetime_column(&mut self, col: usize) -> Result<impl ColumnWriter<DateTime> + '_, SdkError> {
		self.writer::<DateTime>(col, ValueKind::DateTime, "datetime")
	}

	#[inline]
	fn time_column(&mut self, col: usize) -> Result<impl ColumnWriter<Time> + '_, SdkError> {
		self.writer::<Time>(col, ValueKind::Time, "time")
	}

	#[inline]
	fn duration_column(&mut self, col: usize) -> Result<impl ColumnWriter<Duration> + '_, SdkError> {
		self.writer::<Duration>(col, ValueKind::Duration, "duration")
	}

	#[inline]
	fn bool_column(&mut self, col: usize) -> Result<impl ColumnWriter<bool> + '_, SdkError> {
		self.writer::<bool>(col, ValueKind::Bool, "bool")
	}

	#[inline]
	fn utf8_column(&mut self, col: usize) -> Result<impl ColumnWriter<str> + '_, SdkError> {
		self.writer::<str>(col, ValueKind::Utf8, "utf8")
	}

	#[inline]
	fn blob_column(&mut self, col: usize) -> Result<impl ColumnWriter<[u8]> + '_, SdkError> {
		self.writer::<[u8]>(col, ValueKind::Blob, "blob")
	}

	#[inline]
	fn decimal_column(&mut self, col: usize) -> Result<impl ColumnWriter<Decimal> + '_, SdkError> {
		self.writer::<Decimal>(col, ValueKind::Decimal, "decimal")
	}

	fn dictionary_id_column(&mut self, col: usize) -> Result<impl ColumnWriter<DictionaryEntryId> + '_, SdkError> {
		self.writer::<DictionaryEntryId>(col, ValueKind::DictionaryId, "dictionary id")
	}

	#[inline]
	fn push_none(&mut self, col: usize) -> Result<(), SdkError> {
		self.open(col)?;
		let (shape, row) = self.cell(col);
		shape.set_none(row, col);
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
		if self.counts[col] != 0 {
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
			ValueKind::Uint8 => {
				self.copy::<u8>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Uint16 => {
				self.copy::<u16>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Uint32 => {
				self.copy::<u32>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Uint64 => {
				self.copy::<u64>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Uint128 => {
				self.copy::<u128>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Int8 => {
				self.copy::<i8>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Int16 => {
				self.copy::<i16>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Int32 => {
				self.copy::<i32>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Int64 => {
				self.copy::<i64>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Int128 => {
				self.copy::<i128>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Float32 => self.copy::<f32>(col, input, name, mask, |s, c, v| {
				push_cell(s, c, v.filter(|v| !v.is_nan()).as_ref())
			})?,
			ValueKind::Float64 => self.copy::<f64>(col, input, name, mask, |s, c, v| {
				push_cell(s, c, v.filter(|v| !v.is_nan()).as_ref())
			})?,
			ValueKind::Bool => {
				self.copy::<bool>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Date => {
				self.copy::<Date>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::DateTime => {
				self.copy::<DateTime>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Time => {
				self.copy::<Time>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Duration => {
				self.copy::<Duration>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::Decimal => {
				self.copy::<Decimal>(col, input, name, mask, |s, c, v| push_cell(s, c, v.as_ref()))?
			}
			ValueKind::DictionaryId => {
				self.copy::<DictionaryEntryId>(col, input, name, mask, |s, c, v| {
					push_cell(s, c, v.as_ref())
				})?
			}
			ValueKind::Utf8 => {
				self.copy::<&str>(col, input, name, mask, |s, c, v| push_cell::<str>(s, c, v))?
			}
			ValueKind::Blob => {
				self.copy::<&[u8]>(col, input, name, mask, |s, c, v| push_cell::<[u8]>(s, c, v))?
			}
			kind => return Err(column_mismatch(col, kind, "a passed-through cell")),
		}
		self.passed[col] = true;
		Ok(())
	}
}
