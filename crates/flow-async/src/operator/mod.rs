// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "runtime")]
use reifydb_codec::row::layout::RowLayout;
#[cfg(feature = "runtime")]
use reifydb_core::interface::change::ChangeOrigin;
#[cfg(feature = "runtime")]
use reifydb_core::{
	common::ChangeVersion,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::OperatorSample,
};
#[cfg(feature = "runtime")]
use reifydb_core::{
	interface::change::{BatchChange, BatchDiffs, Change, Diffs},
	internal_err,
};
#[cfg(feature = "runtime")]
use reifydb_routine_abi::value_call::{from_batch_diff, rows_layout};
#[cfg(feature = "runtime")]
use reifydb_value::value::Value;
#[cfg(feature = "runtime")]
use reifydb_value::value::duration::Duration;
#[cfg(feature = "runtime")]
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, system_columns::SystemColumn},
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
pub struct BatchTimedOutput {
	pub diffs: BatchDiffs,
	pub changed_at: DateTime,
}

#[cfg(feature = "runtime")]
impl BatchTimedOutput {
	pub fn new(diffs: impl Into<BatchDiffs>, changed_at: DateTime) -> Self {
		Self {
			diffs: diffs.into(),
			changed_at,
		}
	}

	pub fn into_rows(self, layout: Option<&RowLayout>) -> Result<TimedOutput, ValueError> {
		let diffs = match layout {
			Some(layout) => self
				.diffs
				.into_iter()
				.map(|diff| from_batch_diff(diff, layout))
				.collect::<Result<Diffs, ValueError>>()?,
			None if self.diffs.is_empty() => Diffs::new(),
			None => return internal_err!("timed rows have no output layout"),
		};
		Ok(TimedOutput::new(diffs, self.changed_at))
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

	fn takes_batches(&self) -> bool {
		false
	}

	fn apply_batches(
		&mut self,
		_host: &mut dyn HostContext,
		_change: BatchChange,
	) -> Result<BatchChange, ValueError> {
		internal_err!("operator {} takes rows, not batches", self.id().0)
	}

	fn on_timer_batches(
		&mut self,
		_host: &mut dyn HostContext,
		_timer: Timer,
	) -> Result<Option<BatchTimedOutput>, ValueError> {
		internal_err!("operator {} takes rows, not batches", self.id().0)
	}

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

	fn output_dictionaries(&self) -> Vec<(String, String)> {
		Vec::new()
	}

	fn bind_layouts(&mut self, _input: Option<RowLayout>, _output: Option<RowLayout>) -> Result<(), ValueError> {
		Ok(())
	}
}

#[cfg(feature = "runtime")]
pub type BoxedHostOperator = Box<dyn HostOperator>;

#[cfg(feature = "runtime")]
pub(crate) const DERIVED_SYSTEM_COLUMNS: [SystemColumn; 4] =
	[SystemColumn::RowNumbers, SystemColumn::CreatedAt, SystemColumn::UpdatedAt, SystemColumn::Time];

#[cfg(feature = "runtime")]
pub fn latest_row_time<'a>(
	changes: &[Change],
	layouts: &dyn Fn(&ChangeOrigin) -> Option<&'a RowLayout>,
) -> Result<Option<DateTime>, ValueError> {
	let mut latest = None;
	for change in changes {
		for diff in change.diffs.iter() {
			let Some(rows) = diff.post().or_else(|| diff.pre()) else {
				continue;
			};
			let Some(layout) = layouts(diff.origin().unwrap_or(&change.origin)) else {
				continue;
			};
			let layout = rows_layout(layout, rows)?;
			let Some(column) =
				layout.columns().iter().find(|column| column.name == SystemColumn::Time.name())
			else {
				continue;
			};
			for row in rows.iter() {
				if let Value::DateTime(at) = row.value(column.slot) {
					latest = latest.max(Some(at));
				}
			}
		}
	}
	Ok(latest)
}

#[cfg(test)]
mod tests;
