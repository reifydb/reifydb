// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	expression::Expression,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
	internal_err,
	value::batch::{empty_batch, select::take_rows},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	value::{Value, column_view::ColumnView, value_type::ValueType},
};
use tracing::instrument;

use crate::{
	context::FlowContext,
	operator::{
		dictionary::{BoundExpressions, BoundLiterals},
		forward_system_columns,
	},
	txn::Find,
};

pub struct FilterOperator {
	parent_layout: Option<RowLayout>,
	operator: OperatorId,
	conditions: BoundExpressions,
	routines: Routines,
	runtime_context: RuntimeContext,
	ctx: Arc<FlowContext>,
}

impl FilterOperator {
	pub fn new(
		parent_layout: Option<RowLayout>,
		operator: OperatorId,
		conditions: Vec<Expression>,
		routines: Routines,
		runtime_context: RuntimeContext,
		ctx: Arc<FlowContext>,
	) -> Result<Self, ValueError> {
		Ok(Self {
			parent_layout,
			operator,
			conditions: BoundExpressions::new(conditions, false),
			routines,
			runtime_context,
			ctx,
		})
	}

	#[instrument(name = "flow::operator::filter::evaluate", level = "trace", skip_all, fields(rows = columns.num_rows()))]
	fn evaluate<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		columns: &RecordBatch,
		statement: &StatementContext,
	) -> Result<Vec<bool>, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(Vec::new());
		}
		let (columns, lowered_conditions) = self.conditions.bind(txn, literals, columns)?;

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
		let exec_ctx = session.with_eval(columns, row_count);

		let mut mask = vec![true; row_count];

		for result in ResolvedExpr::evaluate_each(&exec_ctx, &lowered_conditions.iter().collect::<Vec<_>>())? {
			let result_col = ColumnView::try_from(&result)?;

			for (row_idx, mask_val) in mask.iter_mut().enumerate() {
				if *mask_val {
					match result_col.get_value(row_idx) {
						Value::Bool(true) => {}
						Value::Bool(false) => *mask_val = false,
						Value::None {
							inner: ValueType::Bool,
						} => *mask_val = false,
						result => {
							return internal_err!(
								"Filter condition did not evaluate to boolean, got: {:?}",
								result
							);
						}
					}
				}
			}
		}

		Ok(mask)
	}

	#[instrument(name = "flow::operator::filter::passing", level = "trace", skip_all, fields(rows = columns.num_rows()))]
	fn filter_passing(&self, columns: &RecordBatch, mask: &[bool]) -> Result<RecordBatch, ValueError> {
		let passing_indices: Vec<usize> =
			mask.iter().enumerate().filter(|&(_, pass)| *pass).map(|(idx, _)| idx).collect();

		if passing_indices.is_empty() {
			Ok(empty_batch())
		} else {
			extract(columns, &passing_indices)
		}
	}
}

impl FilterOperator {
	pub fn id(&self) -> OperatorId {
		self.operator
	}

	pub fn apply<T: Find + ?Sized>(&mut self, txn: &mut T, change: Change) -> Result<Change, ValueError> {
		let mut result = Vec::new();
		let mut literals = None;
		let statement = StatementContext {
			time: change.changed_at,
		};

		for diff in change.diffs {
			match diff {
				Diff::Insert {
					post,
					..
				} => self.apply_filter_insert(txn, &mut literals, &post, &statement, &mut result)?,
				Diff::Update {
					pre,
					post,
					..
				} => self.apply_filter_update(txn, &mut literals, &pre, &post, &statement, &mut result)?,
				Diff::Remove {
					pre,
					..
				} => self.apply_filter_remove(txn, &mut literals, &pre, &statement, &mut result)?,
			}
		}

		Ok(Change::from_flow(self.operator, change.version, result, change.changed_at))
	}
}

impl FilterOperator {
	#[inline]
	pub fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(self.parent_layout.clone())
	}

	#[instrument(name = "flow::operator::filter::insert", level = "trace", skip_all, fields(rows = post.num_rows()))]
	fn apply_filter_insert<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		post: &RecordBatch,
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let mask = self.evaluate(txn, literals, post, statement)?;
		let passing = self.filter_passing(post, &mask)?;
		if passing.num_columns() > 0 {
			result.push(Diff::insert(passing));
		}
		Ok(())
	}

	#[inline]
	#[instrument(name = "flow::operator::filter::remove", level = "trace", skip_all, fields(rows = pre.num_rows()))]
	fn apply_filter_remove<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		pre: &RecordBatch,
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let mask = self.evaluate(txn, literals, pre, statement)?;
		let passing = self.filter_passing(pre, &mask)?;
		if passing.num_columns() > 0 {
			result.push(Diff::remove(passing));
		}
		Ok(())
	}

	#[inline]
	#[instrument(name = "flow::operator::filter::update", level = "trace", skip_all, fields(rows = post.num_rows()))]
	fn apply_filter_update<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		pre: &RecordBatch,
		post: &RecordBatch,
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let pre_mask = self.evaluate(txn, literals, pre, statement)?;
		let post_mask = self.evaluate(txn, literals, post, statement)?;

		let mut updated_idx = Vec::new();
		let mut inserted_idx = Vec::new();
		let mut removed_idx = Vec::new();

		let row_count = pre_mask.len().min(post_mask.len());
		for i in 0..row_count {
			match (pre_mask[i], post_mask[i]) {
				(true, true) => updated_idx.push(i),
				(false, true) => inserted_idx.push(i),
				(true, false) => removed_idx.push(i),
				(false, false) => {}
			}
		}

		if !updated_idx.is_empty() {
			result.push(Diff::update(extract(pre, &updated_idx)?, extract(post, &updated_idx)?));
		}
		if !inserted_idx.is_empty() {
			result.push(Diff::insert(extract(post, &inserted_idx)?));
		}
		if !removed_idx.is_empty() {
			result.push(Diff::remove(extract(pre, &removed_idx)?));
		}
		Ok(())
	}
}

fn extract(columns: &RecordBatch, indices: &[usize]) -> Result<RecordBatch, ValueError> {
	forward_system_columns(&take_rows(columns, indices)?)
}
