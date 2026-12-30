// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem};

use reifydb_codec::row::layout::{RowLayout, rows_layout};
use reifydb_flow::operator::sink::dictionaries::OmittedDictionary;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	common::ChangeVersion,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff, Diffs},
		flow::OperatorCapability,
	},
	internal_err,
	metrics::heap::OperatorSample,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, duration::Duration, system_columns::SystemColumn},
};

use crate::{operator::host::HostContext, transaction::source_watermark::UNSEEN};

pub mod aggregation;
pub mod apply;
pub mod changes;
pub mod distinct;
pub mod extend;
pub mod filter;
pub mod gate;
pub mod guard;
pub mod host;
pub mod join;
pub mod lookup;
pub mod map;
pub mod metrics;
pub mod provider;
pub mod sink;
pub mod sort;
pub mod source;
pub mod state;
pub mod take;
pub mod union;
pub mod window;

pub(crate) const DERIVED_SYSTEM_COLUMNS: [SystemColumn; 2] = [SystemColumn::RowNumbers, SystemColumn::Time];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputOrder {
	Declared,
	Reversed,
}

impl InputOrder {
	pub fn rank(self, index: usize, arity: usize) -> usize {
		match self {
			InputOrder::Declared => index,
			InputOrder::Reversed => arity.saturating_sub(index + 1),
		}
	}
}

#[derive(Debug, Clone)]
pub enum TargetedDiffs {
	All(Diffs),
	PerMember(Vec<Diffs>),
}

impl TargetedDiffs {
	pub fn is_empty(&self) -> bool {
		match self {
			TargetedDiffs::All(diffs) => diffs.is_empty(),
			TargetedDiffs::PerMember(members) => members.iter().all(|diffs| diffs.is_empty()),
		}
	}

	pub fn iter(&self) -> impl Iterator<Item = &Diff> {
		let (all, members): (&[Diff], &[Diffs]) = match self {
			TargetedDiffs::All(diffs) => (diffs.as_slice(), &[]),
			TargetedDiffs::PerMember(members) => (&[], members.as_slice()),
		};
		all.iter().chain(members.iter().flat_map(|diffs| diffs.iter()))
	}

	pub fn diff_count(&self) -> usize {
		self.iter().count()
	}

	pub fn try_map(
		self,
		mut each: impl FnMut(Diffs) -> Result<Diffs, ValueError>,
	) -> Result<TargetedDiffs, ValueError> {
		Ok(match self {
			TargetedDiffs::All(diffs) => TargetedDiffs::All(each(diffs)?),
			TargetedDiffs::PerMember(members) => {
				TargetedDiffs::PerMember(members.into_iter().map(each).collect::<Result<_, _>>()?)
			}
		})
	}

	pub fn row_count(&self) -> usize {
		self.iter().map(Diff::row_count).sum()
	}
}

#[derive(Debug, Default)]
pub struct EmittedDiffs {
	all: Vec<Diff>,
	members: Vec<Vec<Diff>>,
}

impl EmittedDiffs {
	pub fn all(&mut self) -> &mut Vec<Diff> {
		&mut self.all
	}

	pub fn member(&mut self, member: u8) -> &mut Vec<Diff> {
		let index = member as usize;
		if self.members.len() <= index {
			self.members.resize_with(index + 1, Vec::new);
		}
		&mut self.members[index]
	}

	pub fn take(&mut self, operator: OperatorId) -> Result<TargetedDiffs, ValueError> {
		let all = mem::take(&mut self.all);
		let members = mem::take(&mut self.members);
		if members.is_empty() {
			return Ok(TargetedDiffs::All(all.into()));
		}
		if !all.is_empty() {
			return internal_err!(
				"operator {} emitted to all children and to single members in one call",
				operator.0
			);
		}
		Ok(TargetedDiffs::PerMember(members.into_iter().map(Diffs::from).collect()))
	}
}

#[derive(Debug, Clone)]
pub struct OperatorOutput {
	pub diffs: TargetedDiffs,
	pub changed_at: DateTime,
}

impl From<Change> for OperatorOutput {
	fn from(change: Change) -> Self {
		Self::all(change.diffs, change.changed_at)
	}
}

impl OperatorOutput {
	pub fn all(diffs: impl Into<Diffs>, changed_at: DateTime) -> Self {
		Self {
			diffs: TargetedDiffs::All(diffs.into()),
			changed_at,
		}
	}

	pub fn targeted(diffs: TargetedDiffs, changed_at: DateTime) -> Self {
		Self {
			diffs,
			changed_at,
		}
	}

	pub fn is_empty(&self) -> bool {
		self.diffs.is_empty()
	}

	pub fn append(&mut self, operator: OperatorId, next: OperatorOutput) -> Result<(), ValueError> {
		self.changed_at = self.changed_at.max(next.changed_at);
		if next.diffs.is_empty() {
			return Ok(());
		}
		if self.diffs.is_empty() {
			self.diffs = next.diffs;
			return Ok(());
		}
		match (&mut self.diffs, next.diffs) {
			(TargetedDiffs::All(diffs), TargetedDiffs::All(more)) => diffs.extend(more),
			(TargetedDiffs::PerMember(members), TargetedDiffs::PerMember(more)) => {
				if members.len() < more.len() {
					members.resize_with(more.len(), Diffs::new);
				}
				for (diffs, more) in members.iter_mut().zip(more) {
					diffs.extend(more);
				}
			}
			_ => {
				return internal_err!(
					"operator {} emitted to all children and to single members in one call",
					operator.0
				);
			}
		}
		Ok(())
	}

	pub fn fan_out(
		self,
		operator: OperatorId,
		version: ChangeVersion,
		children: &[OperatorId],
		declared_members: usize,
		pending: &mut HashMap<OperatorId, Vec<Change>>,
	) -> Result<(), ValueError> {
		match self.diffs {
			TargetedDiffs::All(diffs) => {
				if diffs.is_empty() {
					return Ok(());
				}
				if declared_members > 0 {
					return internal_err!(
						"operator {} emitted to all children but declares {} members",
						operator.0,
						declared_members
					);
				}
				let change = Change::from_flow(operator, version, diffs, self.changed_at);
				for child in children {
					pending.entry(*child).or_default().push(change.clone());
				}
			}
			TargetedDiffs::PerMember(members) => {
				if declared_members == 0 {
					let Some(member) = members.iter().position(|diffs| !diffs.is_empty()) else {
						return Ok(());
					};
					return internal_err!(
						"operator {} emitted to member {} but declares no members",
						operator.0,
						member
					);
				}
				if members.len() > children.len() {
					return internal_err!(
						"operator {} emitted to member {} but has {} children",
						operator.0,
						members.len() - 1,
						children.len()
					);
				}
				for (child, diffs) in children.iter().zip(members) {
					if diffs.is_empty() {
						continue;
					}
					pending.entry(*child).or_default().push(Change::from_flow(
						operator,
						version,
						diffs,
						self.changed_at,
					));
				}
			}
		}
		Ok(())
	}
}

pub trait HostOperator: Send {
	fn id(&self) -> OperatorId;

	fn capabilities(&self) -> &[OperatorCapability];

	fn input_order(&self) -> InputOrder {
		InputOrder::Declared
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError>;

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		_timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		Ok(None)
	}

	fn on_tick(&mut self, _host: &mut dyn HostContext) -> Result<Option<OperatorOutput>, ValueError> {
		Ok(None)
	}

	fn batches_timers(&self) -> bool {
		false
	}

	fn on_timers(
		&mut self,
		_host: &mut dyn HostContext,
		_timers: Vec<Timer>,
	) -> Result<Vec<Option<OperatorOutput>>, ValueError> {
		internal_err!("operator {} does not batch timers", self.id().0)
	}

	fn seal_span(&self) -> Option<Duration> {
		None
	}

	fn forget(&self) -> Option<Duration> {
		None
	}

	fn member_states(&self) -> Vec<OperatorId> {
		Vec::new()
	}

	fn member_seal_spans(&self) -> Vec<Option<Duration>> {
		Vec::new()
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

	fn omitted_dictionaries(&self) -> Vec<OmittedDictionary> {
		Vec::new()
	}

	fn bind_layouts(&mut self, _input: Option<RowLayout>, _output: Option<RowLayout>) -> Result<(), ValueError> {
		Ok(())
	}
}

pub type BoxedHostOperator = Box<dyn HostOperator>;

pub fn latest_row_time<'a>(
	changes: &[Change],
	layouts: &dyn Fn(&ChangeOrigin) -> Option<&'a RowLayout>,
) -> Result<Option<DateTime>, ValueError> {
	let mut latest = None;
	each_row_time(changes, layouts, &mut |at| latest = latest.max(Some(at)))?;
	Ok(latest)
}

pub fn row_times<'a>(
	changes: &[Change],
	layouts: &dyn Fn(&ChangeOrigin) -> Option<&'a RowLayout>,
) -> Result<Vec<DateTime>, ValueError> {
	let mut times = Vec::new();
	each_row_time(changes, layouts, &mut |at| {
		if at > UNSEEN {
			times.push(at);
		}
	})?;
	Ok(times)
}

fn each_row_time<'a>(
	changes: &[Change],
	layouts: &dyn Fn(&ChangeOrigin) -> Option<&'a RowLayout>,
	visit: &mut dyn FnMut(DateTime),
) -> Result<(), ValueError> {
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
					visit(at);
				}
			}
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests;
