// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
		flow::OperatorCapability,
	},
	metrics::heap::OperatorSample,
	state::timer::TimerKind,
};
use reifydb_flow::{error::FlowGraphError, operator::source::mark_diffs};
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
		let change = self.decode_left(host, change)?;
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
				self.apply_right(host, &diff, source, &mut reads, &mut result)?;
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
		mark_diffs(&mut result, &self.output_sumtypes)?;
		Ok(Change::from_flow(self.config.operator, version, result, change.changed_at))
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
		mark_diffs(&mut result, &self.output_sumtypes)?;
		Ok(Some(TimedOutput::new(result, host.now())))
	}

	fn input_order(&self) -> InputOrder {
		InputOrder::Reversed
	}

	fn seal_span(&self) -> Option<Duration> {
		self.config.left_drop
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(Some(RowLayout::from_schema(
			&self.builder(&self.config.left_schema)
				.schema(&self.config.left_schema, &self.config.right_schema),
		)?
		.with_system_columns(
			SystemColumn::ALL.into_iter().filter(|column| {
				*column == SystemColumn::RowNumbers || self.left_system.contains(column)
			}),
		)?))
	}
}
