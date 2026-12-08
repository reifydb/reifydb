// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::error::diagnostic::query::unsupported_in_column_layout;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::volcano::{
	layout::NO_COLUMNS,
	query::{QueryContext, QueryNode},
};

pub(crate) struct UnsupportedColumnScanNode {
	what: String,
}

impl UnsupportedColumnScanNode {
	pub fn new(what: String) -> Self {
		Self {
			what,
		}
	}
}

impl QueryNode for UnsupportedColumnScanNode {
	fn layout(&self) -> &RowLayout {
		&NO_COLUMNS
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Err(ValueError(Box::new(unsupported_in_column_layout(&self.what))))
	}
}
