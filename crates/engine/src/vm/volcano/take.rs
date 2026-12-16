// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::vm::volcano::query::{QueryContext, QueryNode};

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
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if self.remaining == 0 {
			if !self.pulled {
				self.pulled = true;
				self.input.next(rx, ctx)?;
			}
			return Ok(None);
		}
		self.pulled = true;
		let row = self.input.next(rx, ctx)?;
		if row.is_some() {
			self.remaining -= 1;
		}
		Ok(row)
	}

	fn describe(&self) -> (&'static str, String) {
		("TakeNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}
