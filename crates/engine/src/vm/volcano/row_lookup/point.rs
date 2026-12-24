// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{interface::resolved::object::ResolvedObject, key::row::RowKey};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use crate::vm::volcano::{
	query::{Next, QueryContext, QueryNode},
	row_lookup::{fetched, get_object_id, lookup_rows},
	scan::stored::StoredRows,
};

pub(crate) struct RowPointLookupNode {
	source: ResolvedObject,
	row_number: u64,
	context: Arc<QueryContext>,
	stored: StoredRows,
	system_columns: Vec<SystemColumn>,
	exhausted: bool,
}

impl RowPointLookupNode {
	pub fn new(
		source: ResolvedObject,
		row_number: u64,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let (stored, system_columns) = lookup_rows(&source, &context, rx)?;

		Ok(Self {
			source,
			row_number,
			context,
			stored,
			system_columns,
			exhausted: false,
		})
	}
}

impl QueryNode for RowPointLookupNode {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(name = "volcano::lookup::point::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.exhausted {
			return Ok(Next::Done);
		}
		self.exhausted = true;

		let object_id = get_object_id(&self.source)?;
		let row_number = RowNumber(self.row_number);
		let encoded_key = RowKey::new(object_id, row_number);

		let Some(multi_values) = rx.get(&[encoded_key.into()])?.pop().flatten() else {
			return Ok(Next::Done);
		};
		let found = fetched(&self.system_columns, multi_values.bytes, row_number, multi_values.version.0)?;
		Ok(self.stored.rows(rx, &self.context, vec![found])?.pop_front().into())
	}

	fn describe(&self) -> (&'static str, String) {
		("RowPointLookupNode", self.source.name().to_string())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
