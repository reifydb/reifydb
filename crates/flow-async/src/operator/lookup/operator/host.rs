// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
		flow::OperatorCapability,
	},
	internal_err,
	metrics::heap::OperatorSample,
	state::timer::TimerKind,
};
use reifydb_flow::error::FlowGraphError;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, system_columns::SystemColumn},
};

use crate::{
	operator::{
		HostOperator, InputOrder, TimedOutput,
		drops::seal_drops,
		host::HostContext,
		join::{
			column::joined_layout,
			rows::{SideRows, decode_side},
		},
		lookup::operator::{CAPABILITIES, ChangeReads, LookupOperator},
		state::seal::ledger::{FiredAt, SealLedger},
	},
	timer::Timer,
};

impl HostOperator for LookupOperator {
	fn id(&self) -> OperatorId {
		self.config.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		CAPABILITIES
	}

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default().with_drops(seal_drops(
			self.config.left_drop.is_some(),
			&self.sealed_inserts,
			&self.sealed_updates,
			&self.sealed_removes,
		)))
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		self.apply_rows(host, change)
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		if timer.kind == TimerKind::ForgetPass {
			SealLedger::advance(host, FiredAt::of(&timer))?;
			self.forget.free_due(host, FiredAt::of(&timer))?;
		}
		Ok(None)
	}

	fn on_tick(&mut self, host: &mut dyn HostContext) -> Result<Option<TimedOutput>, ValueError> {
		let mut result = Vec::new();
		self.flush_due(host, &mut result)?;
		if result.is_empty() {
			return Ok(None);
		}
		Ok(Some(TimedOutput::new(result, host.now())))
	}

	fn input_order(&self) -> InputOrder {
		InputOrder::Reversed
	}

	fn seal_span(&self) -> Option<Duration> {
		self.config.left_drop
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(Some(joined_layout(
			&self.config.left_user_layout,
			&self.config.right_user_layout,
			&self.config.alias,
			false,
			self.config.join_type,
			SystemColumn::ALL.into_iter().filter(|column| {
				*column == SystemColumn::RowNumbers || self.left_system.contains(column)
			}),
		)?))
	}
}

impl LookupOperator {
	pub(crate) fn joined_output(&self) -> Result<RowLayout, ValueError> {
		match self.output_layout()? {
			Some(layout) => Ok(layout),
			None => internal_err!("lookup {} has no output layout", self.config.operator.0),
		}
	}

	fn side(
		&self,
		host: &mut dyn HostContext,
		origin: &ChangeOrigin,
		rows: Arc<[Row]>,
	) -> Result<SideRows, ValueError> {
		let Some(layout) = self.input_layout(origin) else {
			return internal_err!(
				"lookup {} has no input layout for rows from {:?}",
				self.config.operator.0,
				origin
			);
		};
		match self.is_right(origin) {
			true => SideRows::new(layout, rows),
			false => decode_side(host, layout, rows, &self.left_kept),
		}
	}

	fn apply_rows(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		if let ChangeOrigin::Flow(from_node) = &change.origin
			&& *from_node == self.config.operator
		{
			return Ok(Change::from_flow(
				self.config.operator,
				change.version,
				Vec::new(),
				DateTime::default(),
			));
		}

		let version = change.version;
		let source = version.source;
		let parent_origin = change.origin.clone();
		let mut result = Vec::with_capacity(change.diffs.len());
		let mut reads = ChangeReads::default();
		let mut admitted = None;
		let statement = StatementContext {
			time: change.changed_at,
		};
		for diff in change.diffs {
			let origin = diff.origin().cloned().unwrap_or_else(|| parent_origin.clone());
			if self.is_right(&origin) {
				let (pre, post) = match diff {
					Diff::Insert {
						post,
						..
					} => (None, Some(self.side(host, &origin, post)?)),
					Diff::Update {
						pre,
						post,
						..
					} => (
						Some(self.side(host, &origin, pre)?),
						Some(self.side(host, &origin, post)?),
					),
					Diff::Remove {
						pre,
						..
					} => (Some(self.side(host, &origin, pre)?), None),
				};
				self.apply_right(host, pre.as_ref(), post.as_ref(), source, &mut reads, &mut result)?;
				continue;
			}
			if !matches!(origin, ChangeOrigin::Flow(from_node) if from_node == self.config.left_node) {
				return Err(ValueError::from(FlowGraphError::UnknownDiffOrigin {
					operator: "Lookup",
					origin: None,
				}));
			}
			match diff {
				Diff::Insert {
					post,
					..
				} => {
					let post = self.side(host, &origin, post)?;
					if let Some((_, post)) =
						self.drop_sealed(host, &mut admitted, None, post, &self.sealed_inserts)?
					{
						self.apply_insert(
							host,
							&post,
							source,
							&mut reads,
							&statement,
							&mut result,
						)?
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					let pre = self.side(host, &origin, pre)?;
					if let Some((_, pre)) =
						self.drop_sealed(host, &mut admitted, None, pre, &self.sealed_removes)?
					{
						self.apply_remove(host, &pre, &mut result)?
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => {
					let pre = self.side(host, &origin, pre)?;
					let post = self.side(host, &origin, post)?;
					if let Some((Some(pre), post)) = self.drop_sealed(
						host,
						&mut admitted,
						Some(pre),
						post,
						&self.sealed_updates,
					)? {
						self.apply_update(
							host,
							&pre,
							&post,
							source,
							&mut reads,
							&statement,
							&mut result,
						)?
					}
				}
			}
		}

		self.flush_due(host, &mut result)?;
		Ok(Change::from_flow(self.config.operator, version, result, change.changed_at))
	}
}
