// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_buffer::NullBuffer;
use reifydb_codec::row::shape::RowShape;
use reifydb_core::common::TimeSource;
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::{ColumnView, ViewData},
		container::temporal_array::datetimes,
		datetime::DateTime,
		value_type::ValueType,
	},
};

use crate::error::EngineError;

pub(crate) fn populator_index(time: &TimeSource, shape: &RowShape) -> Option<usize> {
	let TimeSource::Event {
		ts,
	} = time
	else {
		return None;
	};
	shape.find_field_index(ts).filter(|&index| shape.fields()[index].constraint.get_type() == ValueType::DateTime)
}

pub(crate) struct EventColumn<'v> {
	values: Option<(&'v [DateTime], Option<NullBuffer>)>,
}

impl<'v> EventColumn<'v> {
	pub(crate) fn new(view: Option<ColumnView<'v>>) -> Self {
		let values = view.and_then(|view| match view.data {
			ViewData::DateTime(array) => Some((datetimes(array), view.logical_nulls())),
			_ => None,
		});
		Self {
			values,
		}
	}

	pub(crate) fn at(&self, row: usize) -> Option<DateTime> {
		let (values, nulls) = self.values.as_ref()?;
		match nulls {
			Some(nulls) if nulls.is_null(row) => None,
			_ => Some(values[row]),
		}
	}
}

pub(crate) struct RowTime<'a> {
	object: &'a str,
	shape: &'a RowShape,
	source: Source<'a>,
}

enum Source<'a> {
	None,
	Processing,
	Event {
		ts: &'a str,
		field: Option<usize>,
		values: EventColumn<'a>,
	},
}

impl<'a> RowTime<'a> {
	pub(crate) fn new(
		object: &'a str,
		time: &'a TimeSource,
		shape: &'a RowShape,
		view: Option<ColumnView<'a>>,
	) -> Self {
		let source = match time {
			TimeSource::None => Source::None,
			TimeSource::Processing => Source::Processing,
			TimeSource::Event {
				ts,
			} => Source::Event {
				ts,
				field: shape.find_field_index(ts),
				values: EventColumn::new(view),
			},
		};
		Self {
			object,
			shape,
			source,
		}
	}

	pub(crate) fn inserted(
		&self,
		index: usize,
		row: &[u8],
		arrival: DateTime,
	) -> Result<Option<DateTime>, ValueError> {
		match &self.source {
			Source::None => Ok(None),
			Source::Processing => Ok(Some(arrival)),
			Source::Event {
				ts,
				field,
				values,
			} => self.populated(ts, *field, values, index, row).map(Some),
		}
	}

	pub(crate) fn updated(
		&self,
		index: usize,
		row: &[u8],
		previous_time: Option<DateTime>,
	) -> Result<Option<DateTime>, ValueError> {
		match &self.source {
			Source::None => Ok(None),
			Source::Processing => Ok(previous_time),
			Source::Event {
				ts,
				field,
				values,
			} => self.populated(ts, *field, values, index, row).map(Some),
		}
	}

	fn populated(
		&self,
		ts: &str,
		field: Option<usize>,
		values: &EventColumn<'_>,
		index: usize,
		row: &[u8],
	) -> Result<DateTime, ValueError> {
		if let Some(time) = values.at(index) {
			return Ok(time);
		}
		let field = field.ok_or_else(|| EngineError::TimePopulatorMissing {
			object: self.object.to_string(),
			column: ts.to_string(),
		})?;
		let shape = self.shape;
		if *shape.fields()[field].constraint.get_type().inner_type() == ValueType::DateTime
			&& shape.is_defined(row, field)
		{
			return Ok(shape.get::<DateTime>(row, field));
		}
		Err(EngineError::TimePopulatorNotDateTime {
			object: self.object.to_string(),
			column: ts.to_string(),
			found: format!("{:?}", shape.get_value(row, field)),
		}
		.into())
	}
}

#[cfg(test)]
mod tests;
