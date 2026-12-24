// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_flow::error::{FlowGraphError, FlowOperatorError};
use reifydb_flow_window::{
	drops::seal_drops,
	state::seal::ledger::{FiredAt, SealLedger},
	timer::Timer,
};
use reifydb_model::{
	error::diagnostic::operation::natural_join_no_shared_column,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
		flow::OperatorCapability,
	},
	internal_err,
	metrics::heap::OperatorSample,
	state::timer::TimerKind,
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{Value, datetime::DateTime, duration::Duration, row_number::RowNumber, system_columns::SystemColumn},
};

use crate::operator::{
	HostOperator, InputOrder, OperatorOutput,
	host::HostContext,
	join::{
		column::joined_layout,
		operator::{CAPABILITIES, JoinOperator},
		state::{JoinSide, JoinState},
	},
	take::{enum_columns, system_slot},
};

impl HostOperator for JoinOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		CAPABILITIES
	}

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default().with_drops(seal_drops(
			self.widest_drop().is_some(),
			&self.sealed_inserts,
			&self.sealed_updates,
			&self.sealed_removes,
		)))
	}

	fn input_order(&self) -> InputOrder {
		InputOrder::Reversed
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		let system = SystemColumn::ALL.into_iter().filter(|column| {
			*column == SystemColumn::RowNumbers
				|| (*column != SystemColumn::Sequence && self.left_system.contains(column))
		});
		Ok(Some(joined_layout(
			&self.left_user_layout,
			&self.right_user_layout,
			&self.alias,
			self.natural,
			self.join_type,
			system,
		)?))
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		self.apply_rows(host, change)
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<OperatorOutput>, ValueError> {
		if timer.kind == TimerKind::ForgetPass {
			SealLedger::advance(host, FiredAt::of(&timer))?;
			self.free_due_join_rows(host, FiredAt::of(&timer))?;
		}
		Ok(None)
	}

	fn seal_span(&self) -> Option<Duration> {
		self.widest_drop()
	}
}

impl JoinOperator {
	fn apply_rows(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		if let ChangeOrigin::Flow(from_node) = &change.origin
			&& *from_node == self.operator
		{
			return Ok(OperatorOutput::all(Vec::new(), DateTime::default()));
		}

		if self.natural && self.left_exprs.is_empty() {
			return Err(error!(natural_join_no_shared_column(
				Fragment::None,
				"the left input",
				self.alias.as_deref().unwrap_or("the right input")
			)));
		}

		self.statement = StatementContext {
			time: change.changed_at,
		};
		self.bound.borrow_mut().clear();
		let mut state = JoinState::new(
			enum_columns(self.left_layout.as_ref()),
			enum_columns(self.right_layout.as_ref()),
		);
		let mut result = Vec::with_capacity(change.diffs.len() * 2);

		let parent_origin = change.origin.clone();
		let coalesces = self.strategy.coalesces_right_replace(self.ignores_right_changes());
		let mut diffs = change.diffs.into_iter().peekable();
		let mut admitted = (None, None);
		while let Some(diff) = diffs.next() {
			let diff_origin = diff.origin().cloned().unwrap_or_else(|| parent_origin.clone());
			let side = self.determine_side_from_origin(&diff_origin).ok_or_else(|| {
				ValueError::from(FlowGraphError::UnknownDiffOrigin {
					operator: "Join",
					origin: None,
				})
			})?;
			self.require_time(side, &diff_origin, &diff)?;
			let replaces = coalesces
				&& side == JoinSide::Right && matches!(diff, Diff::Remove { .. })
				&& diffs.peek().is_some_and(|next| {
					matches!(next, Diff::Insert { .. })
						&& self.determine_side_from_origin(
							&next.origin()
								.cloned()
								.unwrap_or_else(|| parent_origin.clone()),
						) == Some(JoinSide::Right)
				});
			if replaces {
				let (
					Diff::Remove {
						pre,
						..
					},
					Some(Diff::Insert {
						post,
						..
					}),
				) = (diff, diffs.next())
				else {
					return internal_err!("join right replace lost its remove and insert pair");
				};
				let pre = self.entry(host, side, pre)?;
				let post = self.entry(host, side, post)?;
				let (_, post) =
					self.drop_sealed(host, &mut admitted, side, None, post, &self.sealed_inserts)?;
				self.apply_join_replace(host, &pre, &post, &mut state, &mut result)?;
				continue;
			}
			match diff {
				Diff::Insert {
					post,
					..
				} => {
					let post = self.entry(host, side, post)?;
					let (_, post) = self.drop_sealed(
						host,
						&mut admitted,
						side,
						None,
						post,
						&self.sealed_inserts,
					)?;
					if post.num_rows() > 0 {
						self.apply_join_insert(host, &post, side, &mut state, &mut result)?
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					let pre = self.entry(host, side, pre)?;
					let (_, pre) = self.drop_sealed(
						host,
						&mut admitted,
						side,
						None,
						pre,
						&self.sealed_removes,
					)?;
					if pre.num_rows() > 0 {
						self.apply_join_remove(host, &pre, side, &mut state, &mut result)?
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => {
					let (pre, post) = (self.entry(host, side, pre)?, self.entry(host, side, post)?);
					let (pre, post) = self.drop_sealed(
						host,
						&mut admitted,
						side,
						Some(pre),
						post,
						&self.sealed_updates,
					)?;
					if let Some(pre) = pre
						&& post.num_rows() > 0
					{
						self.apply_join_update(
							host,
							&pre,
							&post,
							side,
							&mut state,
							&mut result,
						)?
					}
				}
			}
		}

		Ok(OperatorOutput::all(result, change.changed_at))
	}

	fn require_time(&self, side: JoinSide, origin: &ChangeOrigin, diff: &Diff) -> Result<(), ValueError> {
		let ChangeOrigin::Flow(operator) = origin else {
			return internal_err!("join {} received a diff that no flow operator emitted", self.operator.0);
		};
		let layout = match side {
			JoinSide::Left => self.left_layout.as_ref(),
			JoinSide::Right => self.right_layout.as_ref(),
		};
		let Some(layout) = layout else {
			return internal_err!("join {} has no input layout for its {:?} side", self.operator.0, side);
		};
		let sides: [&[Row]; 2] = match diff {
			Diff::Insert {
				post,
				..
			} => [post, &[]],
			Diff::Update {
				pre,
				post,
				..
			} => [pre, post],
			Diff::Remove {
				pre,
				..
			} => [pre, &[]],
		};
		for rows in sides.into_iter().filter(|rows| !rows.is_empty()) {
			let read = rows_layout(layout, rows)?;
			let time = system_slot(&read, SystemColumn::Time);
			let number = system_slot(&read, SystemColumn::RowNumbers);
			for row in rows {
				if matches!(time.map(|slot| row.value(slot)), Some(Value::DateTime(_))) {
					continue;
				}
				let row = match number.map(|slot| row.value(slot)) {
					Some(Value::Uint64(number)) => RowNumber(number),
					other => {
						return internal_err!(
							"a join input row carries no row number: {:?}",
							other
						);
					}
				};
				return Err(FlowOperatorError::RowWithoutTime {
					operator: *operator,
					row,
				}
				.into());
			}
		}
		Ok(())
	}
}
