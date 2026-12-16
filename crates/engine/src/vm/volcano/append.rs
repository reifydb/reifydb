// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::error::diagnostic::query::append_requires_deferred_view;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::vm::volcano::{
	layout::NO_COLUMNS,
	query::{QueryContext, QueryNode},
};

pub(crate) struct UnsupportedAppendNode {
	fragment: Fragment,
}

impl UnsupportedAppendNode {
	pub fn new(fragment: Fragment) -> Self {
		Self {
			fragment,
		}
	}
}

impl QueryNode for UnsupportedAppendNode {
	fn layout(&self) -> &RowLayout {
		&NO_COLUMNS
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Err(ValueError(Box::new(append_requires_deferred_view(self.fragment.clone()))))
	}

	fn describe(&self) -> (&'static str, String) {
		("UnsupportedAppendNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
