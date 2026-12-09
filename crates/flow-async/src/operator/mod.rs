// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_arith::aggregate::max;
#[cfg(feature = "runtime")]
use arrow_arith::boolean::{is_null, or};
#[cfg(feature = "runtime")]
use arrow_array::{Array, BooleanArray, Scalar};
use arrow_array::{ArrayRef, RecordBatch, TimestampNanosecondArray};
#[cfg(feature = "runtime")]
use arrow_ord::cmp::gt_eq;
#[cfg(feature = "runtime")]
use arrow_schema::DataType;
#[cfg(feature = "runtime")]
use reifydb_codec::row::layout::RowLayout;
#[cfg(feature = "runtime")]
use reifydb_core::{
	common::ChangeVersion,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	internal,
	metrics::heap::OperatorSample,
};
use reifydb_core::{
	interface::change::{Change, Diffs},
	internal_err,
};
#[cfg(feature = "runtime")]
use reifydb_value::value::system_columns::system_column;
#[cfg(feature = "runtime")]
use reifydb_value::value::{container::temporal_array::datetimes, duration::Duration};
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::ViewData,
		container::temporal_array::{datetime_array, datetime_timezone, datetime_to_native},
		datetime::DateTime,
		system_columns::{SystemColumn, column_view, with_system_column},
	},
};

#[cfg(feature = "runtime")]
use crate::{operator::host::HostContext, timer::Timer};

#[cfg(feature = "runtime")]
pub mod aggregation;
#[cfg(feature = "runtime")]
pub mod append;
#[cfg(feature = "runtime")]
pub mod apply;
#[cfg(feature = "runtime")]
pub mod changes;
#[cfg(feature = "runtime")]
pub mod distinct;
pub mod drops;
#[cfg(feature = "runtime")]
pub mod extend;
#[cfg(feature = "runtime")]
pub mod filter;
#[cfg(feature = "runtime")]
pub mod gate;
#[cfg(feature = "runtime")]
pub mod guard;
#[cfg(feature = "runtime")]
pub mod host;
#[cfg(feature = "runtime")]
pub mod join;
#[cfg(feature = "runtime")]
pub mod lookup;
#[cfg(feature = "runtime")]
pub mod map;
#[cfg(feature = "runtime")]
pub mod metrics;
#[cfg(feature = "runtime")]
pub mod provider;
#[cfg(feature = "runtime")]
pub mod sink;
#[cfg(feature = "runtime")]
pub mod sort;
#[cfg(feature = "runtime")]
pub mod source;
pub mod state;
pub mod state_access;
#[cfg(feature = "runtime")]
pub mod take;
#[cfg(feature = "runtime")]
pub mod window;

#[cfg(feature = "runtime")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputOrder {
	Declared,
	Reversed,
}

#[cfg(feature = "runtime")]
impl InputOrder {
	pub fn rank(self, index: usize, arity: usize) -> usize {
		match self {
			InputOrder::Declared => index,
			InputOrder::Reversed => arity.saturating_sub(index + 1),
		}
	}
}

#[cfg(feature = "runtime")]
pub struct TimedOutput {
	pub diffs: Diffs,
	pub changed_at: DateTime,
}

#[cfg(feature = "runtime")]
impl TimedOutput {
	pub fn new(diffs: impl Into<Diffs>, changed_at: DateTime) -> Self {
		Self {
			diffs: diffs.into(),
			changed_at,
		}
	}

	pub fn into_change(self, operator: OperatorId, version: ChangeVersion) -> Change {
		Change::from_flow(operator, version, self.diffs, self.changed_at)
	}
}

#[cfg(feature = "runtime")]
pub trait HostOperator: Send {
	fn id(&self) -> OperatorId;

	fn capabilities(&self) -> &[OperatorCapability];

	fn input_order(&self) -> InputOrder {
		InputOrder::Declared
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError>;

	fn on_timer(&mut self, _host: &mut dyn HostContext, _timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		Ok(None)
	}

	fn on_tick(&mut self, _host: &mut dyn HostContext) -> Result<Option<TimedOutput>, ValueError> {
		Ok(None)
	}

	fn batches_timers(&self) -> bool {
		false
	}

	fn on_timers(
		&mut self,
		_host: &mut dyn HostContext,
		_timers: Vec<Timer>,
	) -> Result<Vec<Option<TimedOutput>>, ValueError> {
		internal_err!("operator {} does not batch timers", self.id().0)
	}

	fn seal_span(&self) -> Option<Duration> {
		None
	}

	fn forget(&self) -> Option<Duration> {
		None
	}

	fn sample(&self) -> Option<OperatorSample> {
		None
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(None)
	}
}

#[cfg(feature = "runtime")]
pub type BoxedHostOperator = Box<dyn HostOperator>;

#[cfg(feature = "runtime")]
pub(crate) const DERIVED_SYSTEM_COLUMNS: [SystemColumn; 4] =
	[SystemColumn::RowNumbers, SystemColumn::CreatedAt, SystemColumn::UpdatedAt, SystemColumn::Time];

pub fn latest_row_time(changes: &[Change]) -> Result<Option<DateTime>, ValueError> {
	let mut latest = None;
	for change in changes {
		for columns in change.diffs.iter().filter_map(|diff| diff.post().or_else(|| diff.pre())) {
			latest = latest.max(time_array(columns)?.and_then(max).map(DateTime::from_nanos));
		}
	}
	Ok(latest)
}

#[cfg_attr(not(feature = "runtime"), allow(dead_code))]
pub(crate) fn stamp_output_created(diffs: &mut Diffs, at: DateTime) -> Result<(), ValueError> {
	for diff in diffs.iter_mut() {
		for columns in diff.batches_mut() {
			let rows = columns.num_rows();
			for column in [SystemColumn::CreatedAt, SystemColumn::UpdatedAt] {
				*columns = with_system_column(
					columns.clone(),
					column,
					Arc::new(datetime_array(vec![at; rows])),
				)?;
			}
		}
	}
	Ok(())
}

fn time_array(columns: &RecordBatch) -> Result<Option<&TimestampNanosecondArray>, ValueError> {
	let Some(view) = column_view(columns, SystemColumn::Time.name())? else {
		return Ok(None);
	};
	match &view.data {
		ViewData::DateTime(array) => Ok(Some(*array)),
		_ => internal_err!("system column #time holds {}", view.base_type()),
	}
}

#[cfg(feature = "runtime")]
pub(crate) fn row_times(columns: &RecordBatch) -> Result<Vec<Option<DateTime>>, ValueError> {
	let Some(view) = column_view(columns, SystemColumn::Time.name())? else {
		return Ok(Vec::new());
	};
	match &view.data {
		ViewData::DateTime(array) => Ok(datetimes(array)
			.iter()
			.enumerate()
			.map(|(row, time)| array.is_valid(row).then_some(*time))
			.collect()),
		_ => internal_err!("system column #time holds {}", view.base_type()),
	}
}

#[cfg(feature = "runtime")]
pub(crate) fn time_at_or_after(batch: &RecordBatch, from: DateTime) -> Result<BooleanArray, ValueError> {
	let Some(times) = system_column(batch, SystemColumn::Time) else {
		return Ok(BooleanArray::from(vec![true; batch.num_rows()]));
	};
	let zone = match times.data_type() {
		DataType::Timestamp(_, zone) => zone.clone(),
		_ => None,
	};
	let threshold = Scalar::new(TimestampNanosecondArray::from(vec![from.to_nanos()]).with_timezone_opt(zone));
	let open = gt_eq(times, &threshold).map_err(|err| ValueError(Box::new(internal!(err.to_string()))))?;
	or(&open, &is_null(times).map_err(|err| ValueError(Box::new(internal!(err.to_string()))))?)
		.map_err(|err| ValueError(Box::new(internal!(err.to_string()))))
}

#[cfg_attr(not(feature = "runtime"), allow(dead_code))]
pub(crate) fn time_column(times: impl IntoIterator<Item = Option<DateTime>>) -> ArrayRef {
	Arc::new(
		TimestampNanosecondArray::from_iter(times.into_iter().map(|time| time.map(datetime_to_native)))
			.with_timezone(datetime_timezone()),
	)
}

#[cfg(test)]
mod tests;
