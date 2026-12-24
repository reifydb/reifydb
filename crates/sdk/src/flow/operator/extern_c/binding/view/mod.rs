// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod cell;

use std::{any::type_name, collections::HashMap, marker::PhantomData, ops::Range, rc::Rc};

use reifydb_codec::tag::ValueKind;
use reifydb_model::internal_error;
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
		try_from::{FromValueError, TryFromValue},
	},
};

use crate::{
	error::SdkError,
	flow::operator::{
		change::{BorrowedChange, BorrowedColumn, BorrowedColumns, BorrowedDiff},
		view::{
			BorrowedCell, ChangeView, ColumnCursor, ColumnsView, CursorValue, DiffView, RowView,
			in_process::DictionaryValues,
		},
	},
};

type Entries<'a> = Option<&'a HashMap<DictionaryEntryId, Value>>;

struct ExternCNames<'a> {
	columns: BorrowedColumns<'a>,
	dictionary: Option<&'a DictionaryValues>,
}

impl<'a> ExternCNames<'a> {
	fn new(columns: BorrowedColumns<'a>, dictionary: Option<&'a DictionaryValues>) -> Rc<Self> {
		Rc::new(Self {
			columns,
			dictionary,
		})
	}

	fn column(&self, name: &str) -> Option<(BorrowedColumn<'a>, Entries<'a>)> {
		let column = self.columns.column(name)?;
		let entries = self.dictionary.and_then(|dictionary| dictionary.get(&column.index()));
		Some((column, entries))
	}
}

fn read_cell<'a, T: BorrowedCell<'a>>(
	col: &BorrowedColumn<'a>,
	entries: Entries<'a>,
	index: usize,
) -> Result<Option<T>, SdkError> {
	if !col.defined_at(index)? {
		return Ok(None);
	}
	let Some(entries) = entries.filter(|_| !T::READS_ENTRY_ID) else {
		return T::read_borrowed(col, index);
	};
	let Some(id) = col.dictionary_id_at(index)? else {
		return Ok(None);
	};
	match entries.get(&id) {
		Some(value) => T::read_value(value, col),
		None => Err(missing_entry(col, id)),
	}
}

fn missing_entry(col: &BorrowedColumn<'_>, id: DictionaryEntryId) -> SdkError {
	SdkError::Engine(internal_error!("column {} has no dictionary entry for id {}", col.name(), id.to_u128()))
}

fn value_cell<T: TryFromValue>(value: &Value, col: &BorrowedColumn<'_>) -> Result<Option<T>, SdkError> {
	match value {
		Value::None {
			..
		} => Ok(None),
		value => T::try_from_value(value).map(Some).map_err(|err| {
			let reason = match err {
				FromValueError::TypeMismatch {
					..
				} => ColumnReadReason::WrongType,
				FromValueError::OutOfRange {
					..
				} => ColumnReadReason::DoesNotFit,
				FromValueError::NoneValue {
					..
				} => panic!("column {} reached conversion as none", col.name()),
			};
			read_error::<T>(col, reason)
		}),
	}
}

#[derive(Clone)]
pub struct ExternCRowView<'a> {
	names: Rc<ExternCNames<'a>>,
	index: usize,
}

impl<'a> ExternCRowView<'a> {
	fn read<T: BorrowedCell<'a>>(&self, name: &str) -> Result<Option<T>, SdkError> {
		match self.names.column(name) {
			Some((col, entries)) => read_cell(&col, entries, self.index),
			None => Ok(None),
		}
	}
}

impl<'a> RowView for ExternCRowView<'a> {
	fn is_defined(&self, name: &str) -> Result<bool, SdkError> {
		let Some((col, entries)) = self.names.column(name) else {
			return Ok(false);
		};
		if !col.defined_at(self.index)? {
			return Ok(false);
		}
		let Some(entries) = entries else {
			return Ok(true);
		};
		match col.dictionary_id_at(self.index)? {
			Some(id) if !entries.contains_key(&id) => Err(missing_entry(&col, id)),
			Some(_) => Ok(true),
			None => Ok(false),
		}
	}

	fn utf8(&self, name: &str) -> Result<Option<&str>, SdkError> {
		self.read(name)
	}

	fn blob(&self, name: &str) -> Result<Option<&[u8]>, SdkError> {
		self.read(name)
	}

	fn bool(&self, name: &str) -> Result<Option<bool>, SdkError> {
		self.read(name)
	}

	fn u8(&self, name: &str) -> Result<Option<u8>, SdkError> {
		self.read(name)
	}

	fn u16(&self, name: &str) -> Result<Option<u16>, SdkError> {
		self.read(name)
	}

	fn u32(&self, name: &str) -> Result<Option<u32>, SdkError> {
		self.read(name)
	}

	fn u64(&self, name: &str) -> Result<Option<u64>, SdkError> {
		self.read(name)
	}

	fn u128(&self, name: &str) -> Result<Option<u128>, SdkError> {
		self.read(name)
	}

	fn i8(&self, name: &str) -> Result<Option<i8>, SdkError> {
		self.read(name)
	}

	fn i16(&self, name: &str) -> Result<Option<i16>, SdkError> {
		self.read(name)
	}

	fn i32(&self, name: &str) -> Result<Option<i32>, SdkError> {
		self.read(name)
	}

	fn i64(&self, name: &str) -> Result<Option<i64>, SdkError> {
		self.read(name)
	}

	fn i128(&self, name: &str) -> Result<Option<i128>, SdkError> {
		self.read(name)
	}

	fn f32(&self, name: &str) -> Result<Option<f32>, SdkError> {
		self.read(name)
	}

	fn f64(&self, name: &str) -> Result<Option<f64>, SdkError> {
		self.read(name)
	}

	fn decimal(&self, name: &str) -> Result<Option<Decimal>, SdkError> {
		self.read(name)
	}

	fn date(&self, name: &str) -> Result<Option<Date>, SdkError> {
		self.read(name)
	}

	fn datetime(&self, name: &str) -> Result<Option<DateTime>, SdkError> {
		self.read(name)
	}

	fn time(&self, name: &str) -> Result<Option<Time>, SdkError> {
		self.read(name)
	}

	fn duration(&self, name: &str) -> Result<Option<Duration>, SdkError> {
		self.read(name)
	}

	fn dictionary_id(&self, name: &str) -> Result<Option<DictionaryEntryId>, SdkError> {
		self.read(name)
	}

	fn row_number(&self) -> Option<RowNumber> {
		self.names.columns.row_numbers().get(self.index)
	}

	fn row_time(&self) -> Option<DateTime> {
		self.names.columns.times().get(self.index)
	}
}

pub struct ExternCCursor<'a, T> {
	col: BorrowedColumn<'a>,
	entries: Entries<'a>,
	_value: PhantomData<fn() -> T>,
}

impl<'a, T: BorrowedCell<'a>> ColumnCursor<T> for ExternCCursor<'a, T> {
	fn get(&self, index: usize) -> Result<Option<T>, SdkError> {
		if index >= self.col.row_count() {
			return Err(SdkError::InvalidInput(format!(
				"row {index} is out of range for column {} with {} rows",
				self.col.name(),
				self.col.row_count()
			)));
		}
		read_cell(&self.col, self.entries, index)
	}
}

fn read_error<T: ?Sized>(col: &BorrowedColumn<'_>, reason: ColumnReadReason) -> SdkError {
	SdkError::ColumnRead {
		column: col.name().to_string(),
		column_type: col.field_type(),
		target: type_name::<T>(),
		reason,
	}
}

impl<'a> BorrowedColumns<'a> {
	pub fn row(self, index: usize) -> Option<ExternCRowView<'a>> {
		if index >= self.row_count() {
			return None;
		}
		Some(ExternCRowView {
			names: ExternCNames::new(self, None),
			index,
		})
	}

	pub fn rows(self) -> ExternCRowViewIter<'a> {
		let count = self.row_count();
		let names = ExternCNames::new(self, None);
		ExternCRowViewIter {
			names,
			indices: 0..count,
		}
	}
}

pub struct ExternCRowViewIter<'a> {
	names: Rc<ExternCNames<'a>>,
	indices: Range<usize>,
}

impl<'a> Iterator for ExternCRowViewIter<'a> {
	type Item = ExternCRowView<'a>;

	fn next(&mut self) -> Option<ExternCRowView<'a>> {
		let index = self.indices.next()?;
		Some(ExternCRowView {
			names: Rc::clone(&self.names),
			index,
		})
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.indices.size_hint()
	}
}

pub struct ExternCColumnsView<'a> {
	names: Rc<ExternCNames<'a>>,
}

impl<'a> ColumnsView for ExternCColumnsView<'a> {
	type Row<'r>
		= ExternCRowView<'r>
	where
		Self: 'r;
	type Cursor<'c, T>
		= ExternCCursor<'c, T>
	where
		Self: 'c,
		T: CursorValue<'c> + 'c;

	fn row_count(&self) -> usize {
		self.names.columns.row_count()
	}

	fn column<'c, T: CursorValue<'c> + 'c>(&'c self, name: &str) -> Result<Option<ExternCCursor<'c, T>>, SdkError> {
		Ok(self.names.column(name).map(|(col, entries)| ExternCCursor {
			col,
			entries,
			_value: PhantomData,
		}))
	}

	fn row(&self, index: usize) -> Option<ExternCRowView<'_>> {
		if index >= self.names.columns.row_count() {
			return None;
		}
		Some(ExternCRowView {
			names: Rc::clone(&self.names),
			index,
		})
	}

	fn dictionary_of(&self, name: &str) -> Result<Option<DictionaryId>, SdkError> {
		Ok(self.names.column(name).and_then(|(col, _)| col.dictionary()))
	}

	fn kind_of(&self, name: &str) -> Result<Option<ValueKind>, SdkError> {
		Ok(self.names.column(name).map(|(col, _)| ValueKind::of_type(&col.field_type())))
	}

	fn row_numbers(&self) -> RowNumbers<'_> {
		self.names.columns.row_numbers()
	}

	fn times(&self) -> RowTimes<'_> {
		self.names.columns.times()
	}
}

impl<'a> ColumnsView for BorrowedColumns<'a> {
	type Row<'r>
		= ExternCRowView<'r>
	where
		Self: 'r;
	type Cursor<'c, T>
		= ExternCCursor<'c, T>
	where
		Self: 'c,
		T: CursorValue<'c> + 'c;

	fn row_count(&self) -> usize {
		BorrowedColumns::row_count(self)
	}

	fn column<'c, T: CursorValue<'c> + 'c>(&'c self, name: &str) -> Result<Option<ExternCCursor<'c, T>>, SdkError> {
		Ok(BorrowedColumns::column(self, name).map(|col| ExternCCursor {
			col,
			entries: None,
			_value: PhantomData,
		}))
	}

	fn row(&self, index: usize) -> Option<ExternCRowView<'_>> {
		self.clone().row(index)
	}

	fn dictionary_of(&self, name: &str) -> Result<Option<DictionaryId>, SdkError> {
		Ok(BorrowedColumns::column(self, name).and_then(|col| col.dictionary()))
	}

	fn kind_of(&self, name: &str) -> Result<Option<ValueKind>, SdkError> {
		Ok(BorrowedColumns::column(self, name).map(|col| ValueKind::of_type(&col.field_type())))
	}

	fn row_numbers(&self) -> RowNumbers<'_> {
		BorrowedColumns::row_numbers(self)
	}

	fn times(&self) -> RowTimes<'_> {
		BorrowedColumns::times(self)
	}
}

pub struct ExternCChangeView<'a> {
	change: BorrowedChange<'a>,
	dictionary: &'a [[DictionaryValues; 2]],
}

impl<'a> ExternCChangeView<'a> {
	pub fn new(change: BorrowedChange<'a>, dictionary: &'a [[DictionaryValues; 2]]) -> Self {
		Self {
			change,
			dictionary,
		}
	}
}

pub struct ExternCDiffView<'a> {
	diff: BorrowedDiff<'a>,
	dictionary: Option<&'a [DictionaryValues; 2]>,
}

impl<'a> DiffView for ExternCDiffView<'a> {
	type Columns<'c>
		= ExternCColumnsView<'c>
	where
		Self: 'c;

	fn kind(&self) -> DiffType {
		self.diff.kind()
	}

	fn pre(&self) -> Option<ExternCColumnsView<'_>> {
		match self.diff.kind() {
			DiffType::Update | DiffType::Remove => Some(ExternCColumnsView {
				names: ExternCNames::new(self.diff.pre(), self.dictionary.map(|[pre, _]| pre)),
			}),
			DiffType::Insert => None,
		}
	}

	fn post(&self) -> Option<ExternCColumnsView<'_>> {
		match self.diff.kind() {
			DiffType::Insert | DiffType::Update => Some(ExternCColumnsView {
				names: ExternCNames::new(self.diff.post(), self.dictionary.map(|[_, post]| post)),
			}),
			DiffType::Remove => None,
		}
	}
}

impl<'a> ChangeView for ExternCChangeView<'a> {
	type Diff<'d>
		= ExternCDiffView<'d>
	where
		Self: 'd;

	fn diff_count(&self) -> usize {
		self.change.diff_count()
	}

	fn diff(&self, index: usize) -> Option<ExternCDiffView<'_>> {
		self.change.diff_at(index).map(|diff| ExternCDiffView {
			diff,
			dictionary: self.dictionary.get(index),
		})
	}
}
