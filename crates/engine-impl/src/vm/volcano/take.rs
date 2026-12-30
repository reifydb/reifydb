// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

pub(crate) struct TakeNode {
	input: Box<dyn QueryNode>,
	remaining: usize,
	pulled: bool,
}

impl TakeNode {
	pub(crate) fn new(input: Box<dyn QueryNode>, take: usize) -> Result<Self, ValueError> {
		Ok(Self {
			input,
			remaining: take,
			pulled: false,
		})
	}
}

impl QueryNode for TakeNode {
	fn layout(&self) -> &RowLayout {
		self.input.layout()
	}

	#[instrument(name = "volcano::take::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.remaining == 0 {
			if !self.pulled {
				if let Next::Pending(wait) = self.input.next(rx, ctx)? {
					return Ok(Next::Pending(wait));
				}
				self.pulled = true;
			}
			return Ok(Next::Done);
		}
		self.pulled = true;
		let next = self.input.next(rx, ctx)?;
		if matches!(next, Next::Row(_)) {
			self.remaining -= 1;
		}
		Ok(next)
	}

	fn describe(&self) -> (&'static str, String) {
		("TakeNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}
