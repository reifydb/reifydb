// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use arrow_array::RecordBatch;
use reifydb_codec::{key::encode_u64_asc, row::layout::RowLayout};
use reifydb_core::{
	expression::Expression,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	key::operator::state::{
		GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, group_key::IntoGroupStateKey,
	},
	metrics::heap::{HeapSize, OperatorSample},
	value::batch::{empty_batch, select::take_rows},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_flow::{context::FlowContext, operator::source::decode_change};
use reifydb_macro::operator_state;
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	value::{Value, column_view::ColumnView, row_number::RowNumber, system_columns::row_numbers},
};
use tracing::instrument;

use crate::operator::{
	HostOperator,
	host::HostContext,
	state_access::{get, remove, set},
};

#[operator_state]
#[derive(Clone, Default)]
struct VisibilityMarker {
	visible: bool,
}

impl HeapSize for VisibilityMarker {
	fn heap_size(&self) -> usize {
		0
	}
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct VisibilityKey(RowNumber);

impl HeapSize for VisibilityKey {
	fn heap_size(&self) -> usize {
		0
	}
}

impl IntoGroupStateKey for &VisibilityKey {
	fn into_group_state_key(self) -> GroupStateKey {
		OperatorStateKey::inner_encoded(GroupId::ROOT, KeyspaceId::GATE_VISIBILITY, encode_u64_asc(self.0.0))
	}
}

pub struct GateOperator {
	parent_layout: Option<RowLayout>,
	operator: OperatorId,
	lowered_conditions: Vec<ResolvedExpr>,
	routines: Routines,
	runtime_context: RuntimeContext,
	ctx: Arc<FlowContext>,
}

impl GateOperator {
	pub fn new(
		parent_layout: Option<RowLayout>,
		operator: OperatorId,
		conditions: Vec<Expression>,
		routines: Routines,
		runtime_context: RuntimeContext,
		ctx: Arc<FlowContext>,
	) -> Result<Self, ValueError> {
		let lowered_conditions: Vec<ResolvedExpr> =
			conditions.into_iter().map(|condition| ResolvedExpr::new(condition)).collect();

		Ok(Self {
			parent_layout,
			operator,
			lowered_conditions,
			routines,
			runtime_context,
			ctx,
		})
	}

	pub(crate) fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(self.parent_layout.clone())
	}

	fn evaluate(&self, columns: &RecordBatch, statement: &StatementContext) -> Result<Vec<bool>, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(Vec::new());
		}

		let session = EvalContext {
			params: &self.ctx.params,
			symbols: &self.ctx.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			statement,
			identity: self.ctx.identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		};
		let exec_ctx = session.with_eval(columns.clone(), row_count);

		let mut mask = vec![true; row_count];

		for result in
			ResolvedExpr::evaluate_each(&exec_ctx, &self.lowered_conditions.iter().collect::<Vec<_>>())?
		{
			let result_col = ColumnView::try_from(&result)?;

			for (row_idx, mask_val) in mask.iter_mut().enumerate() {
				if *mask_val {
					match result_col.get_value(row_idx) {
						Value::Bool(true) => {}
						Value::Bool(false) => *mask_val = false,
						_ => *mask_val = false,
					}
				}
			}
		}

		Ok(mask)
	}

	fn is_visible(&mut self, host: &mut dyn HostContext, rn: RowNumber) -> Result<bool, ValueError> {
		Ok(get::<_, VisibilityMarker>(host, from_ref(&VisibilityKey(rn)))?.remove(0).is_some())
	}

	fn mark_visible(&mut self, host: &mut dyn HostContext, rn: RowNumber) -> Result<(), ValueError> {
		set(
			host,
			vec![(
				VisibilityKey(rn),
				VisibilityMarker {
					visible: true,
				},
			)],
		)
	}

	fn mark_invisible(&mut self, host: &mut dyn HostContext, rn: RowNumber) -> Result<(), ValueError> {
		remove(host, from_ref(&VisibilityKey(rn)))
	}
}

impl HostOperator for GateOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn sample(&self) -> Option<OperatorSample> {
		None
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let change = decode_change(host, change)?;
		let mut result = Vec::new();
		let statement = StatementContext {
			time: change.changed_at,
		};

		for diff in change.diffs {
			match diff {
				Diff::Insert {
					post,
					..
				} => self.apply_gate_insert(host, &post, &statement, &mut result)?,
				Diff::Update {
					pre,
					post,
					..
				} => self.apply_gate_update(host, pre, post, &statement, &mut result)?,
				Diff::Remove {
					pre,
					..
				} => self.apply_gate_remove(host, pre, &mut result)?,
			}
		}

		Ok(Change::from_flow(self.operator, change.version, result, change.changed_at))
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}

impl GateOperator {
	#[inline]
	#[instrument(name = "flow::operator::gate::insert", level = "trace", skip_all, fields(rows = post.num_rows()))]
	fn apply_gate_insert(
		&mut self,
		host: &mut dyn HostContext,
		post: &RecordBatch,
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let post_row_numbers = row_numbers(post)?;
		if post_row_numbers.is_empty() {
			let mask = self.evaluate(post, statement)?;
			let passing_indices: Vec<usize> =
				mask.iter().enumerate().filter(|&(_, pass)| *pass).map(|(idx, _)| idx).collect();
			if !passing_indices.is_empty() {
				result.push(Diff::insert(take_rows(post, &passing_indices)?));
			}
			return Ok(());
		}

		let mask = self.evaluate(post, statement)?;
		let mut passing_indices = Vec::new();
		for (i, &pass) in mask.iter().enumerate() {
			let rn = post_row_numbers[i];
			if pass {
				self.mark_visible(host, rn)?;
				passing_indices.push(i);
			}
		}
		if !passing_indices.is_empty() {
			result.push(Diff::insert(take_rows(post, &passing_indices)?));
		}
		Ok(())
	}

	#[inline]
	#[instrument(name = "flow::operator::gate::update", level = "trace", skip_all, fields(rows = post.num_rows()))]
	fn apply_gate_update(
		&mut self,
		host: &mut dyn HostContext,
		pre: RecordBatch,
		post: RecordBatch,
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		if row_numbers(&post)?.is_empty() {
			result.push(Diff::update(pre, post));
			return Ok(());
		}

		let mask = self.evaluate(&post, statement)?;
		let mut update_indices = Vec::new();
		let mut insert_indices = Vec::new();

		for (i, (&rn, &mask_val)) in row_numbers(&post)?.iter().zip(mask.iter()).enumerate() {
			if self.is_visible(host, rn)? {
				update_indices.push(i);
			} else if mask_val {
				self.mark_visible(host, rn)?;
				insert_indices.push(i);
			}
		}

		if !update_indices.is_empty() {
			result.push(Diff::update(
				take_rows(&pre, &update_indices)?,
				take_rows(&post, &update_indices)?,
			));
		}
		if !insert_indices.is_empty() {
			result.push(Diff::insert(take_rows(&post, &insert_indices)?));
		}
		Ok(())
	}

	#[inline]
	#[instrument(name = "flow::operator::gate::remove", level = "trace", skip_all, fields(rows = pre.num_rows()))]
	fn apply_gate_remove(
		&mut self,
		host: &mut dyn HostContext,
		pre: RecordBatch,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let pre_row_numbers = row_numbers(&pre)?;
		if pre_row_numbers.is_empty() {
			result.push(Diff::Remove {
				pre,
				origin: None,
			});
			return Ok(());
		}

		let mut remove_indices = Vec::new();
		for (i, &rn) in pre_row_numbers.iter().enumerate() {
			if self.is_visible(host, rn)? {
				self.mark_invisible(host, rn)?;
				remove_indices.push(i);
			}
		}

		if !remove_indices.is_empty() {
			result.push(Diff::remove(take_rows(&pre, &remove_indices)?));
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
