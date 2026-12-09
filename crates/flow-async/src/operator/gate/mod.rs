// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::{
	key::encode_u64_asc,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::{
	expression::Expression,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	internal_err,
	key::operator::state::{
		GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, group_key::IntoGroupStateKey,
	},
	metrics::heap::{HeapSize, OperatorSample},
	value::batch::empty_batch,
};
use reifydb_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_flow::{context::FlowContext, operator::source::decode_change};
use reifydb_macro::operator_state;
use reifydb_routine_abi::{registry::Routines, value_call::rows_layout};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	value::{Value, row_number::RowNumber, system_columns::SystemColumn},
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
	input_layout: Option<RowLayout>,
	operator: OperatorId,
	conditions: Vec<Expression>,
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
		Ok(Self {
			input_layout: parent_layout.clone(),
			parent_layout,
			operator,
			conditions,
			routines,
			runtime_context,
			ctx,
		})
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	pub(crate) fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(self.parent_layout.clone())
	}

	fn evaluate(
		&self,
		layout: &RowLayout,
		rows: &[Row],
		statement: &StatementContext,
	) -> Result<Vec<bool>, ValueError> {
		if rows.is_empty() {
			return Ok(Vec::new());
		}
		let layout = rows_layout(layout, rows)?;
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
		let mut mask = vec![true; rows.len()];
		for condition in &self.conditions {
			let condition = RowExpr::bind(condition, &layout, &session)?;
			for (row, mask_val) in rows.iter().zip(mask.iter_mut()) {
				if *mask_val && !matches!(condition.eval(row, statement)?, Value::Bool(true)) {
					*mask_val = false;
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
		let Some(input) = self.input_layout.clone() else {
			return internal_err!("gate {} has no input layout", self.operator.0);
		};
		let (layout, change) = decode_change(host, &input, change)?;
		let mut result = Vec::new();
		let statement = StatementContext {
			time: change.changed_at,
		};
		for diff in change.diffs {
			match diff {
				Diff::Insert {
					post,
					..
				} => self.apply_gate_insert(host, &layout, &post, &statement, &mut result)?,
				Diff::Update {
					pre,
					post,
					..
				} => self.apply_gate_update(host, &layout, &pre, &post, &statement, &mut result)?,
				Diff::Remove {
					pre,
					..
				} => self.apply_gate_remove(host, &layout, &pre, &mut result)?,
			}
		}
		Ok(Change::from_flow(self.operator, change.version, result, change.changed_at))
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}

fn row_numbers(layout: &RowLayout, rows: &[Row]) -> Result<Vec<RowNumber>, ValueError> {
	let layout = rows_layout(layout, rows)?;
	let Some(slot) = layout
		.columns()
		.iter()
		.find(|column| column.name == SystemColumn::RowNumbers.name())
		.map(|column| column.slot)
	else {
		return Ok(Vec::new());
	};
	rows.iter()
		.map(|row| match row.value(slot) {
			Value::Uint64(row) => Ok(RowNumber(row)),
			other => internal_err!("gate row number holds {}", other.get_type()),
		})
		.collect()
}

fn picked(rows: &[Row], picks: &[usize]) -> Vec<Row> {
	picks.iter().map(|&row| rows[row].clone()).collect()
}

impl GateOperator {
	#[inline]
	#[instrument(name = "flow::operator::gate::insert", level = "trace", skip_all, fields(rows = post.len()))]
	fn apply_gate_insert(
		&mut self,
		host: &mut dyn HostContext,
		layout: &RowLayout,
		post: &[Row],
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let post_row_numbers = row_numbers(layout, post)?;
		if post_row_numbers.is_empty() {
			let mask = self.evaluate(layout, post, statement)?;
			let passing_indices: Vec<usize> =
				mask.iter().enumerate().filter(|&(_, pass)| *pass).map(|(idx, _)| idx).collect();
			if !passing_indices.is_empty() {
				result.push(Diff::insert(picked(post, &passing_indices)));
			}
			return Ok(());
		}

		let mask = self.evaluate(layout, post, statement)?;
		let mut passing_indices = Vec::new();
		for (i, &pass) in mask.iter().enumerate() {
			let rn = post_row_numbers[i];
			if pass {
				self.mark_visible(host, rn)?;
				passing_indices.push(i);
			}
		}
		if !passing_indices.is_empty() {
			result.push(Diff::insert(picked(post, &passing_indices)));
		}
		Ok(())
	}

	#[inline]
	#[instrument(name = "flow::operator::gate::update", level = "trace", skip_all, fields(rows = post.len()))]
	fn apply_gate_update(
		&mut self,
		host: &mut dyn HostContext,
		layout: &RowLayout,
		pre: &[Row],
		post: &[Row],
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let post_row_numbers = row_numbers(layout, post)?;
		if post_row_numbers.is_empty() {
			result.push(Diff::update(pre.to_vec(), post.to_vec()));
			return Ok(());
		}

		let mask = self.evaluate(layout, post, statement)?;
		let mut update_indices = Vec::new();
		let mut insert_indices = Vec::new();

		for (i, (&rn, &mask_val)) in post_row_numbers.iter().zip(mask.iter()).enumerate() {
			if self.is_visible(host, rn)? {
				update_indices.push(i);
			} else if mask_val {
				self.mark_visible(host, rn)?;
				insert_indices.push(i);
			}
		}

		if !update_indices.is_empty() {
			result.push(Diff::update(picked(pre, &update_indices), picked(post, &update_indices)));
		}
		if !insert_indices.is_empty() {
			result.push(Diff::insert(picked(post, &insert_indices)));
		}
		Ok(())
	}

	#[inline]
	#[instrument(name = "flow::operator::gate::remove", level = "trace", skip_all, fields(rows = pre.len()))]
	fn apply_gate_remove(
		&mut self,
		host: &mut dyn HostContext,
		layout: &RowLayout,
		pre: &[Row],
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let pre_row_numbers = row_numbers(layout, pre)?;
		if pre_row_numbers.is_empty() {
			result.push(Diff::remove(pre.to_vec()));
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
			result.push(Diff::remove(picked(pre, &remove_indices)));
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
