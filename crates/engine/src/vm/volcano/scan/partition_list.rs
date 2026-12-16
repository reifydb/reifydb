// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::internal_error;
use reifydb_rql::query::QueryPlan as RqlQueryPlan;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::volcano::{
	compile::{Mode, compile_in},
	query::{QueryContext, QueryNode},
};

pub(crate) struct PartitionListNode {
	current: Box<dyn QueryNode>,
	rest: VecDeque<RqlQueryPlan>,
	context: Arc<QueryContext>,
	detail: String,
}

impl PartitionListNode {
	pub(crate) fn new(
		plans: Vec<RqlQueryPlan>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
		mode: Mode<'_>,
	) -> Result<Self, ValueError> {
		let count = plans.len();
		let mut rest = VecDeque::from(plans);
		let Some(first) = rest.pop_front() else {
			return Err(internal_error!("a partition list must name at least one partition"));
		};
		let inner = match mode {
			Mode::Type(_) => mode,
			Mode::Run | Mode::Analyze(_) => Mode::Run,
		};
		let current = compile_in(first, rx, context.clone(), inner)?;
		let detail = format!("{} partitions={count}", current.describe().1);
		Ok(Self {
			current,
			rest,
			context,
			detail,
		})
	}
}

impl QueryNode for PartitionListNode {
	fn layout(&self) -> &RowLayout {
		self.current.layout()
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		loop {
			if let Some(row) = self.current.next(rx, ctx)? {
				return Ok(Some(row));
			}
			let Some(plan) = self.rest.pop_front() else {
				return Ok(None);
			};
			self.current = compile_in(plan, rx, self.context.clone(), Mode::Run)?;
		}
	}

	fn describe(&self) -> (&'static str, String) {
		("PartitionListNode", self.detail.clone())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
