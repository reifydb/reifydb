// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_flow::{pick::BoundPick, time_domain::JoinTime};
use reifydb_rql_evaluate::tree::row::RowExpr;
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use super::common::{JoinCondition, JoinMode, JoinShape, list_passing, pick_match};
use crate::vm::volcano::query::{Drain, Next, QueryContext, QueryNode, eval_context_from_query};

struct Loaded {
	left: Vec<Row>,
	right: Vec<Row>,
	left_index: usize,
	right_index: usize,
	matched: bool,
}

pub struct NestedLoopJoinNode {
	left: Box<dyn QueryNode>,
	right: Box<dyn QueryNode>,
	mode: JoinMode,
	shape: JoinShape,
	pick: Option<BoundPick>,
	on: JoinCondition,
	left_rows: Drain,
	right_rows: Drain,
	loaded: Option<Loaded>,
	emitted: u64,
}

impl NestedLoopJoinNode {
	pub(crate) fn new_inner(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		on: Vec<Expression>,
		alias: Option<Fragment>,
		time: JoinTime,
		pick: Option<BoundPick>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		Self::new(left, right, on, alias, time, pick, context, JoinMode::Inner)
	}

	pub(crate) fn new_left(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		on: Vec<Expression>,
		alias: Option<Fragment>,
		time: JoinTime,
		pick: Option<BoundPick>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		Self::new(left, right, on, alias, time, pick, context, JoinMode::Left)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::nested_loop::compile")]
	fn new(
		left: Box<dyn QueryNode>,
		right: Box<dyn QueryNode>,
		on: Vec<Expression>,
		alias: Option<Fragment>,
		time: JoinTime,
		pick: Option<BoundPick>,
		context: Arc<QueryContext>,
		mode: JoinMode,
	) -> Result<Self, ValueError> {
		let shape = JoinShape::new(left.layout(), right.layout(), &alias, &[], mode, time)?;
		let eval = eval_context_from_query(&context);
		let on = JoinCondition::new(
			on.iter().map(|expression| RowExpr::bind(expression, shape.condition(), &eval)).collect(),
		);
		Ok(Self {
			left,
			right,
			mode,
			shape,
			pick,
			on,
			left_rows: Drain::default(),
			right_rows: Drain::default(),
			loaded: None,
			emitted: 0,
		})
	}
}

impl NestedLoopJoinNode {
	fn next_picked(&mut self, statement: &StatementContext) -> Result<Next, ValueError> {
		let (Some(pick), Some(loaded)) = (&self.pick, self.loaded.as_mut()) else {
			return Ok(Next::Done);
		};
		while loaded.left_index < loaded.left.len() {
			let left = &loaded.left[loaded.left_index];
			loaded.left_index += 1;
			let every = (0..loaded.right.len()).collect();
			let passing = list_passing(&self.shape, &mut self.on, left, &loaded.right, every, statement)?;
			let picked =
				pick_match(pick, &loaded.right, passing)?.first().map(|&index| &loaded.right[index]);
			if picked.is_some() || self.mode == JoinMode::Left {
				self.emitted += 1;
				return Ok(Next::Row(self.shape.join(left, picked, self.emitted)?));
			}
		}
		Ok(Next::Done)
	}
}

impl QueryNode for NestedLoopJoinNode {
	fn layout(&self) -> &RowLayout {
		self.shape.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::join::nested_loop::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.loaded.is_none() {
			if let Some(wait) = self.left_rows.fill(&mut self.left, rx, ctx)? {
				return Ok(Next::Pending(wait));
			}
			if let Some(wait) = self.right_rows.fill(&mut self.right, rx, ctx)? {
				return Ok(Next::Pending(wait));
			}
			let left = self.left_rows.take();
			let right = self.right_rows.take();
			self.loaded = Some(Loaded {
				left,
				right,
				left_index: 0,
				right_index: 0,
				matched: false,
			});
		}
		if self.pick.is_some() {
			return self.next_picked(&ctx.statement);
		}
		let Some(loaded) = self.loaded.as_mut() else {
			return Ok(Next::Done);
		};
		while loaded.left_index < loaded.left.len() {
			let left = &loaded.left[loaded.left_index];
			while loaded.right_index < loaded.right.len() {
				let right = &loaded.right[loaded.right_index];
				loaded.right_index += 1;
				let joined = self.shape.join(left, Some(right), self.emitted + 1)?;
				if self.on.holds_evaluating_all(&joined, &ctx.statement)? {
					loaded.matched = true;
					self.emitted += 1;
					return Ok(Next::Row(joined));
				}
			}
			let unmatched = self.mode == JoinMode::Left && !loaded.matched;
			let left_index = loaded.left_index;
			loaded.left_index += 1;
			loaded.right_index = 0;
			loaded.matched = false;
			if unmatched {
				self.emitted += 1;
				return Ok(Next::Row(self.shape.join(&loaded.left[left_index], None, self.emitted)?));
			}
		}
		Ok(Next::Done)
	}

	fn describe(&self) -> (&'static str, String) {
		("NestedLoopJoinNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.left.as_ref(), self.right.as_ref()]
	}
}
