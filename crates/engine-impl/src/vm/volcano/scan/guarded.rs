// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

pub(crate) struct GuardedScan {
	inner: Box<dyn QueryNode>,
	failed: bool,
}

impl GuardedScan {
	pub(crate) fn new(inner: Box<dyn QueryNode>) -> Self {
		Self {
			inner,
			failed: false,
		}
	}
}

impl QueryNode for GuardedScan {
	fn layout(&self) -> &RowLayout {
		self.inner.layout()
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		let next = self.inner.next(rx, ctx);
		self.failed |= next.is_err();
		next
	}

	fn describe(&self) -> (&'static str, String) {
		self.inner.describe()
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		self.inner.children()
	}

	fn failed_in_scan(&self) -> bool {
		self.failed
	}
}
