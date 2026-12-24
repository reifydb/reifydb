// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, marker::PhantomData, rc::Rc};

use reifydb_codec::{
	row::{
		layout::{LayoutColumn, RowLayout},
		view::Row,
	},
	tag::ValueKind,
};
use reifydb_model::interface::change::{Change, Diff};
#[cfg(all(feature = "mount", reifydb_target = "host"))]
use reifydb_value::error::ColumnReadReason;
use reifydb_value::value::{
	Value,
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::{DictionaryEntryId, DictionaryId},
	diff_type::DiffType,
	duration::Duration,
	row_number::RowNumber,
	system_columns::{RowNumbers, RowTimes, SystemColumn},
	time::Time,
};

use super::{ChangeView, ColumnCursor, ColumnsView, CursorValue, DiffView, RowCell, RowView, ViewCell};
#[cfg(all(feature = "mount", reifydb_target = "host"))]
use crate::flow::operator::view::in_process::cell::column_read;
use crate::{
	error::SdkError,
	flow::{
		operator::view::in_process::cell::{cell, missing_entry, read_cell},
		port::DiffDictionaries,
	},
};

mod cell;

pub type DictionaryValues = HashMap<usize, HashMap<DictionaryEntryId, Value>>;

type Entries<'a> = Option<&'a HashMap<DictionaryEntryId, Value>>;

struct RowColumns<'a> {
	rows: &'a [Row],
	layout: &'a RowLayout,
	dictionary: Option<&'a DictionaryValues>,
	positions: HashMap<&'a str, usize>,
	row_numbers: Vec<RowNumber>,
	times: Vec<DateTime>,
	times_defined: Option<Vec<u8>>,
}

impl<'a> RowColumns<'a> {
	fn new(
		rows: &'a [Row],
		layout: &'a RowLayout,
		dictionary: Option<&'a DictionaryValues>,
	) -> Result<Self, SdkError> {
		let mut positions = HashMap::with_capacity(layout.columns().len());
		for (position, column) in layout.columns().iter().enumerate() {
			if SystemColumn::from_name(&column.name).is_none() {
				positions.entry(column.name.as_str()).or_insert(position);
			}
		}
		let row_numbers = match layout.position(SystemColumn::RowNumbers.name()) {
			Some(position) => {
				let mut numbers = Vec::with_capacity(rows.len());
				for row in rows {
					match cell(row, &layout.columns()[position], position)?.value() {
						Ok(Some(Value::Uint64(number))) => numbers.push(RowNumber(*number)),
						_ => return Err(system_read(SystemColumn::RowNumbers)),
					}
				}
				numbers
			}
			None => Vec::new(),
		};
		let (times, times_defined) = match layout.position(SystemColumn::Time.name()) {
			Some(position) => {
				let mut times = Vec::with_capacity(rows.len());
				let mut defined = vec![0u8; rows.len().div_ceil(8)];
				let mut all_defined = true;
				for (index, row) in rows.iter().enumerate() {
					match cell(row, &layout.columns()[position], position)?.value() {
						Ok(Some(Value::DateTime(time))) => {
							defined[index / 8] |= 1 << (index % 8);
							times.push(*time);
						}
						Ok(None) => {
							all_defined = false;
							times.push(DateTime::from_nanos(0));
						}
						_ => return Err(system_read(SystemColumn::Time)),
					}
				}
				(times, (!all_defined).then_some(defined))
			}
			None => (Vec::new(), None),
		};
		Ok(Self {
			rows,
			layout,
			dictionary,
			positions,
			row_numbers,
			times,
			times_defined,
		})
	}

	fn column(&self, name: &str) -> Option<(usize, &'a LayoutColumn)> {
		let position = *self.positions.get(name)?;
		Some((position, &self.layout.columns()[position]))
	}

	fn entries(&self, position: usize) -> Entries<'a> {
		self.dictionary.and_then(|dictionary| dictionary.get(&position))
	}

	fn read<T: ViewCell<'a>>(&self, name: &str, index: usize) -> Result<Option<T>, SdkError> {
		match self.column(name) {
			Some((position, column)) => {
				read_cell(&self.rows[index], column, position, self.entries(position))
			}
			None => Ok(None),
		}
	}

	fn row_numbers(&self) -> RowNumbers<'_> {
		if self.row_numbers.is_empty() {
			return RowNumbers::EMPTY;
		}
		RowNumbers::new(&self.row_numbers, None)
	}

	fn times(&self) -> RowTimes<'_> {
		if self.times.is_empty() {
			return RowTimes::EMPTY;
		}
		RowTimes::new(&self.times, self.times_defined.as_deref().map(|defined| (defined, 0)))
	}
}

#[cfg(all(feature = "mount", reifydb_target = "host"))]
pub(crate) fn entry_ids(
	rows: &[Row],
	column: &LayoutColumn,
	position: usize,
) -> Result<Vec<DictionaryEntryId>, SdkError> {
	let mut ids = Vec::with_capacity(rows.len());
	for row in rows {
		match cell(row, column, position)?.value() {
			Ok(Some(Value::DictionaryId(id, _))) => ids.push(*id),
			Ok(None) => {}
			Ok(Some(_)) => {
				return Err(column_read::<DictionaryEntryId>(column, ColumnReadReason::WrongType));
			}
			Err(reason) => return Err(column_read::<DictionaryEntryId>(column, reason)),
		}
	}
	ids.sort_unstable();
	ids.dedup();
	Ok(ids)
}

fn system_read(column: SystemColumn) -> SdkError {
	SdkError::InvalidInput(format!("system column {} does not hold a {} value", column.name(), column.ty()))
}

pub struct InProcessRowView<'a> {
	columns: Rc<RowColumns<'a>>,
	index: usize,
}

impl<'a> InProcessRowView<'a> {
	fn read<T: ViewCell<'a>>(&self, name: &str) -> Result<Option<T>, SdkError> {
		self.columns.read(name, self.index)
	}
}

impl<'a> RowView for InProcessRowView<'a> {
	fn is_defined(&self, name: &str) -> Result<bool, SdkError> {
		let Some((position, column)) = self.columns.column(name) else {
			return Ok(false);
		};
		let found = cell(&self.columns.rows[self.index], column, position)?;
		let value = match &found {
			RowCell::None => return Ok(false),
			RowCell::Text(_) | RowCell::Bytes(_) => return Ok(true),
			RowCell::Value(value) => &**value,
		};
		Ok(match (self.columns.entries(position), value) {
			(
				_,
				Value::None {
					..
				},
			) => false,
			(Some(entries), Value::DictionaryId(id, _)) if !entries.contains_key(id) => {
				return Err(missing_entry(column, id));
			}
			_ => true,
		})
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
		self.columns.row_numbers().get(self.index)
	}

	fn row_time(&self) -> Option<DateTime> {
		self.columns.times().get(self.index)
	}
}

pub struct InProcessCursor<'c, T> {
	columns: &'c RowColumns<'c>,
	column: &'c LayoutColumn,
	position: usize,
	entries: Entries<'c>,
	_value: PhantomData<fn() -> T>,
}

impl<'c, T: ViewCell<'c>> ColumnCursor<T> for InProcessCursor<'c, T> {
	fn get(&self, index: usize) -> Result<Option<T>, SdkError> {
		let Some(row) = self.columns.rows.get(index) else {
			return Err(SdkError::InvalidInput(format!(
				"row {index} is out of range for column {} with {} rows",
				self.column.name,
				self.columns.rows.len()
			)));
		};
		read_cell(row, self.column, self.position, self.entries)
	}
}

pub struct InProcessColumnsView<'a> {
	columns: Rc<RowColumns<'a>>,
}

impl<'a> InProcessColumnsView<'a> {
	pub fn new(rows: &'a [Row], layout: &'a RowLayout) -> Result<Self, SdkError> {
		Ok(Self {
			columns: Rc::new(RowColumns::new(rows, layout, None)?),
		})
	}
}

impl<'a> ColumnsView for InProcessColumnsView<'a> {
	type Row<'r>
		= InProcessRowView<'r>
	where
		Self: 'r;
	type Cursor<'c, T>
		= InProcessCursor<'c, T>
	where
		Self: 'c,
		T: CursorValue<'c> + 'c;

	fn row_count(&self) -> usize {
		self.columns.rows.len()
	}

	fn row(&self, index: usize) -> Option<InProcessRowView<'_>> {
		if index >= self.columns.rows.len() {
			return None;
		}
		Some(InProcessRowView {
			columns: Rc::clone(&self.columns),
			index,
		})
	}

	fn column<'c, T: CursorValue<'c> + 'c>(
		&'c self,
		name: &str,
	) -> Result<Option<InProcessCursor<'c, T>>, SdkError> {
		let columns: &'c RowColumns<'c> = &self.columns;
		Ok(columns.column(name).map(|(position, column)| InProcessCursor {
			columns,
			column,
			position,
			entries: columns.entries(position),
			_value: PhantomData,
		}))
	}

	fn dictionary_of(&self, name: &str) -> Result<Option<DictionaryId>, SdkError> {
		Ok(self.columns.column(name).and_then(|(_, column)| column.field_type.dictionary_id))
	}

	fn kind_of(&self, name: &str) -> Result<Option<ValueKind>, SdkError> {
		Ok(self.columns.column(name).map(|(_, column)| ValueKind::of_type(&column.field_type.value_type)))
	}

	fn row_numbers(&self) -> RowNumbers<'_> {
		self.columns.row_numbers()
	}

	fn times(&self) -> RowTimes<'_> {
		self.columns.times()
	}
}

#[derive(Clone)]
pub struct InProcessDiffView<'a> {
	kind: DiffType,
	pre: Option<Rc<RowColumns<'a>>>,
	post: Option<Rc<RowColumns<'a>>>,
}

impl<'a> InProcessDiffView<'a> {
	fn new(
		diff: &'a Diff,
		layout: &'a RowLayout,
		dictionary: Option<(&'a DictionaryValues, &'a DictionaryValues)>,
	) -> Result<Self, SdkError> {
		let side = |rows: Option<&'a [Row]>, dictionary: Option<&'a DictionaryValues>| {
			rows.map(|rows| RowColumns::new(rows, layout, dictionary).map(Rc::new)).transpose()
		};
		Ok(Self {
			kind: diff.kind(),
			pre: side(diff.pre().map(|rows| &**rows), dictionary.map(|(pre, _)| pre))?,
			post: side(diff.post().map(|rows| &**rows), dictionary.map(|(_, post)| post))?,
		})
	}
}

impl<'a> DiffView for InProcessDiffView<'a> {
	type Columns<'c>
		= InProcessColumnsView<'c>
	where
		Self: 'c;

	fn kind(&self) -> DiffType {
		self.kind
	}

	fn pre(&self) -> Option<InProcessColumnsView<'_>> {
		self.pre.as_ref().map(|columns| InProcessColumnsView {
			columns: Rc::clone(columns),
		})
	}

	fn post(&self) -> Option<InProcessColumnsView<'_>> {
		self.post.as_ref().map(|columns| InProcessColumnsView {
			columns: Rc::clone(columns),
		})
	}
}

pub struct InProcessChangeView<'a> {
	diffs: Vec<InProcessDiffView<'a>>,
}

impl<'a> InProcessChangeView<'a> {
	pub fn new(
		change: &'a Change,
		layout: &'a RowLayout,
		dictionary: &'a [[DictionaryValues; 2]],
	) -> Result<Self, SdkError> {
		Self::read(change, layout, |index| dictionary.get(index).map(|[pre, post]| (pre, post)))
	}

	pub(crate) fn resolved(
		change: &'a Change,
		layout: &'a RowLayout,
		dictionaries: &'a [DiffDictionaries],
	) -> Result<Self, SdkError> {
		if dictionaries.len() != change.diffs.len() {
			return Err(SdkError::InvalidInput(format!(
				"a change of {} diffs arrived with dictionary values for {}",
				change.diffs.len(),
				dictionaries.len()
			)));
		}
		Self::read(change, layout, |index| dictionaries.get(index).map(|side| (&side.pre, &side.post)))
	}

	fn read(
		change: &'a Change,
		layout: &'a RowLayout,
		dictionary: impl Fn(usize) -> Option<(&'a DictionaryValues, &'a DictionaryValues)>,
	) -> Result<Self, SdkError> {
		let diffs = change
			.diffs
			.iter()
			.enumerate()
			.map(|(index, diff)| InProcessDiffView::new(diff, layout, dictionary(index)))
			.collect::<Result<Vec<_>, SdkError>>()?;
		Ok(Self {
			diffs,
		})
	}
}

impl<'a> ChangeView for InProcessChangeView<'a> {
	type Diff<'d>
		= InProcessDiffView<'d>
	where
		Self: 'd;

	fn diff_count(&self) -> usize {
		self.diffs.len()
	}

	fn diff(&self, index: usize) -> Option<InProcessDiffView<'_>> {
		self.diffs.get(index).cloned()
	}
}
