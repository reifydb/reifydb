// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod in_process;

use std::borrow::Cow;

use reifydb_codec::tag::ValueKind;
use reifydb_value::{
	error::ColumnReadReason,
	value::{
		Value,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::{DictionaryEntryId, DictionaryId},
		diff_type::DiffType,
		duration::Duration,
		row_number::RowNumber,
		system_columns::{RowNumbers, RowTimes},
		time::Time,
	},
};

use crate::{error::SdkError, flow::operator::change::BorrowedColumn};

pub enum RowCell<'a> {
	None,
	Text(&'a str),
	Bytes(&'a [u8]),
	Value(Cow<'a, Value>),
}

impl RowCell<'_> {
	pub fn value(&self) -> Result<Option<&Value>, ColumnReadReason> {
		match self {
			RowCell::None => Ok(None),
			RowCell::Text(_) | RowCell::Bytes(_) => Err(ColumnReadReason::WrongType),
			RowCell::Value(value) => match &**value {
				Value::None {
					..
				} => Ok(None),
				value => Ok(Some(value)),
			},
		}
	}
}

pub trait ViewCell<'a>: Sized {
	const READS_ENTRY_ID: bool = false;

	fn read_cell(cell: RowCell<'a>) -> Result<Option<Self>, ColumnReadReason>;
}

pub trait BorrowedCell<'a>: Sized {
	const READS_ENTRY_ID: bool = false;

	fn read_borrowed(column: &BorrowedColumn<'a>, index: usize) -> Result<Option<Self>, SdkError>;

	fn read_value(value: &'a Value, column: &BorrowedColumn<'_>) -> Result<Option<Self>, SdkError>;
}

pub trait CursorValue<'a>: ViewCell<'a> + BorrowedCell<'a> {}

impl<'a, T: ViewCell<'a> + BorrowedCell<'a>> CursorValue<'a> for T {}

pub trait ColumnCursor<T> {
	fn get(&self, index: usize) -> Result<Option<T>, SdkError>;
}

pub trait RowView {
	fn is_defined(&self, name: &str) -> Result<bool, SdkError>;
	fn utf8(&self, name: &str) -> Result<Option<&str>, SdkError>;
	fn blob(&self, name: &str) -> Result<Option<&[u8]>, SdkError>;
	fn bool(&self, name: &str) -> Result<Option<bool>, SdkError>;
	fn u8(&self, name: &str) -> Result<Option<u8>, SdkError>;
	fn u16(&self, name: &str) -> Result<Option<u16>, SdkError>;
	fn u32(&self, name: &str) -> Result<Option<u32>, SdkError>;
	fn u64(&self, name: &str) -> Result<Option<u64>, SdkError>;
	fn u128(&self, name: &str) -> Result<Option<u128>, SdkError>;
	fn i8(&self, name: &str) -> Result<Option<i8>, SdkError>;
	fn i16(&self, name: &str) -> Result<Option<i16>, SdkError>;
	fn i32(&self, name: &str) -> Result<Option<i32>, SdkError>;
	fn i64(&self, name: &str) -> Result<Option<i64>, SdkError>;
	fn i128(&self, name: &str) -> Result<Option<i128>, SdkError>;
	fn f32(&self, name: &str) -> Result<Option<f32>, SdkError>;
	fn f64(&self, name: &str) -> Result<Option<f64>, SdkError>;
	fn decimal(&self, name: &str) -> Result<Option<Decimal>, SdkError>;
	fn date(&self, name: &str) -> Result<Option<Date>, SdkError>;
	fn datetime(&self, name: &str) -> Result<Option<DateTime>, SdkError>;
	fn time(&self, name: &str) -> Result<Option<Time>, SdkError>;
	fn duration(&self, name: &str) -> Result<Option<Duration>, SdkError>;
	fn dictionary_id(&self, name: &str) -> Result<Option<DictionaryEntryId>, SdkError>;
	fn row_number(&self) -> Option<RowNumber>;
	fn row_time(&self) -> Option<DateTime>;
}

pub trait ColumnsView {
	type Row<'a>: RowView
	where
		Self: 'a;
	type Cursor<'c, T>: ColumnCursor<T>
	where
		Self: 'c,
		T: CursorValue<'c> + 'c;

	fn row_count(&self) -> usize;
	fn row(&self, index: usize) -> Option<Self::Row<'_>>;
	fn column<'c, T: CursorValue<'c> + 'c>(&'c self, name: &str) -> Result<Option<Self::Cursor<'c, T>>, SdkError>;
	fn dictionary_of(&self, name: &str) -> Result<Option<DictionaryId>, SdkError>;
	fn kind_of(&self, name: &str) -> Result<Option<ValueKind>, SdkError>;
	fn row_numbers(&self) -> RowNumbers<'_>;
	fn times(&self) -> RowTimes<'_>;
}

pub trait DiffView {
	type Columns<'a>: ColumnsView
	where
		Self: 'a;

	fn kind(&self) -> DiffType;
	fn pre(&self) -> Option<Self::Columns<'_>>;
	fn post(&self) -> Option<Self::Columns<'_>>;
}

pub trait ChangeView {
	type Diff<'a>: DiffView
	where
		Self: 'a;

	fn diff_count(&self) -> usize;
	fn diff(&self, index: usize) -> Option<Self::Diff<'_>>;
}
