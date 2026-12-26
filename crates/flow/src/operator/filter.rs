// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	error::diagnostic::query::condition_not_boolean,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
	internal_err,
};
use reifydb_routine_abi::{registry::Routines, value_call::rows_layout};
use reifydb_rql_evaluate::expression::context::EvalContext;
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error,
	error::ValueError,
	value::{Value, value_type::ValueType},
};
use tracing::instrument;

use crate::{
	context::FlowContext,
	operator::{
		check_conditions,
		dictionary::{BoundExpressions, BoundLiterals},
		layout_context, typing_layout,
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

	pub fn check(&self) -> Result<(), ValueError> {
		let Some(parent) = self.parent_layout.as_ref() else {
			return Ok(());
		};
		let typing = typing_layout(None, Some(&parent.user_layout()?), &parent.system_columns())?;
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let ctx = layout_context(&self.routines, &self.runtime_context, &self.ctx, &statement);
		check_conditions(typing.as_ref(), self.conditions.expressions(), &ctx)
	}

	#[instrument(name = "flow::operator::filter::evaluate", level = "trace", skip_all, fields(rows = rows.len()))]
	fn evaluate<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		rows: &[Row],
		statement: &StatementContext,
	) -> Result<Vec<bool>, ValueError> {
		if rows.is_empty() {
			return Ok(Vec::new());
		}
		let Some(parent) = self.parent_layout.as_ref() else {
			return internal_err!("filter {} has no input layout", self.operator.0);
		};
		let layout = rows_layout(parent, rows)?;
		let session = EvalContext {
			params: &self.ctx.params,
			symbols: &self.ctx.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			statement,
			identity: self.ctx.identity,
			target: None,
			take: None,
		};
		self.conditions.bind(txn, literals, &layout, &session)?;
		let literals = literals.as_ref().expect("the literals were bound above");
		let bound = self.conditions.rows(txn, literals, rows)?;

		let mut mask = vec![true; rows.len()];
		for (condition, expression) in self.conditions.exprs(literals).iter().zip(self.conditions.expressions())
		{
			for (row, mask_val) in bound.iter().zip(mask.iter_mut()) {
				if *mask_val {
					match condition.eval(row, statement)? {
						Value::Bool(true) => {}
						Value::Bool(false)
						| Value::None {
							inner: ValueType::Bool | ValueType::Any,
						} => *mask_val = false,
						Value::Any(_) => {
							return Err(error!(condition_not_boolean(
								expression.full_fragment_owned(),
								ValueType::Any
							)));
						}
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
				} => {
					let mask = self.evaluate(txn, &mut literals, &post, &statement)?;
					let passing = extract(&post, &mask);
					if !passing.is_empty() {
						result.push(Diff::insert(passing));
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => self.apply_filter_update(txn, &mut literals, &pre, &post, &statement, &mut result)?,
				Diff::Remove {
					pre,
					..
				} => {
					let mask = self.evaluate(txn, &mut literals, &pre, &statement)?;
					let passing = extract(&pre, &mask);
					if !passing.is_empty() {
						result.push(Diff::remove(passing));
					}
				}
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

	#[inline]
	#[instrument(name = "flow::operator::filter::update", level = "trace", skip_all, fields(rows = post.len()))]
	fn apply_filter_update<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		pre: &[Row],
		post: &[Row],
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let pre_mask = self.evaluate(txn, literals, pre, statement)?;
		let post_mask = self.evaluate(txn, literals, post, statement)?;

		let both: Vec<bool> = pre_mask.iter().zip(&post_mask).map(|(pre, post)| *pre && *post).collect();
		let inserted: Vec<bool> = pre_mask.iter().zip(&post_mask).map(|(pre, post)| !*pre && *post).collect();
		let removed: Vec<bool> = pre_mask.iter().zip(&post_mask).map(|(pre, post)| *pre && !*post).collect();

		let updated_pre = extract(pre, &both);
		if !updated_pre.is_empty() {
			result.push(Diff::update(updated_pre, extract(post, &both)));
		}
		let inserted = extract(post, &inserted);
		if !inserted.is_empty() {
			result.push(Diff::insert(inserted));
		}
		let removed = extract(pre, &removed);
		if !removed.is_empty() {
			result.push(Diff::remove(removed));
		}
		Ok(())
	}
}

fn extract(rows: &[Row], mask: &[bool]) -> Vec<Row> {
	rows.iter().zip(mask).filter(|(_, pass)| **pass).map(|(row, _)| row.clone()).collect()
}
