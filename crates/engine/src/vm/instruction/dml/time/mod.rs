// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::RowShape;
use reifydb_core::common::TimeSource;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, value_type::ValueType},
};

use crate::error::EngineError;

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
	},
}

impl<'a> RowTime<'a> {
	pub(crate) fn new(object: &'a str, time: &'a TimeSource, shape: &'a RowShape) -> Self {
		let source = match time {
			TimeSource::None => Source::None,
			TimeSource::Processing => Source::Processing,
			TimeSource::Event {
				ts,
			} => Source::Event {
				ts,
				field: shape.find_field_index(ts),
			},
		};
		Self {
			object,
			shape,
			source,
		}
	}

	pub(crate) fn inserted(&self, row: &[u8], arrival: DateTime) -> Result<Option<DateTime>, ValueError> {
		match &self.source {
			Source::None => Ok(None),
			Source::Processing => Ok(Some(arrival)),
			Source::Event {
				ts,
				field,
			} => self.populated(ts, *field, row).map(Some),
		}
	}

	pub(crate) fn updated(
		&self,
		row: &[u8],
		previous_time: Option<DateTime>,
	) -> Result<Option<DateTime>, ValueError> {
		match &self.source {
			Source::None => Ok(None),
			Source::Processing => Ok(previous_time),
			Source::Event {
				ts,
				field,
			} => self.populated(ts, *field, row).map(Some),
		}
	}

	fn populated(&self, ts: &str, field: Option<usize>, row: &[u8]) -> Result<DateTime, ValueError> {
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
