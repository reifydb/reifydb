// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_catalog_api::vtable::{BaseVTable, VTableContext};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::vm::volcano::{
	query::{Next, QueryContext, QueryNode},
	scan::stored::{StoredRead, overlay_layout, split_against, stored_entries},
};

pub(crate) struct VirtualScanNode {
	virtual_table: Box<dyn BaseVTable>,
	layout: RowLayout,
	ready: VecDeque<Row>,
	source: String,
}

impl VirtualScanNode {
	pub fn new(
		mut virtual_table: Box<dyn BaseVTable>,
		_context: Arc<QueryContext>,
		table_context: VTableContext,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let def = virtual_table.vtable();
		let source = format!("virtual table {}", def.name);
		let reads = def.columns.iter().map(|_| StoredRead::Plain);
		let layout = overlay_layout(stored_entries(&def.columns, 0, reads)?, source.clone())?;
		virtual_table.initialize(rx, table_context)?;

		Ok(Self {
			virtual_table,
			layout,
			ready: VecDeque::new(),
			source,
		})
	}
}

impl QueryNode for VirtualScanNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::scan::virtual::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		loop {
			if let Some(row) = self.ready.pop_front() {
				return Ok(Next::Row(row));
			}
			match self.virtual_table.next(rx)? {
				Some(vtable_batch) => {
					self.ready = split_against(
						&self.layout,
						&vtable_batch.layout,
						vtable_batch.rows,
						&self.source,
					)?
				}
				None => return Ok(Next::Done),
			}
		}
	}

	fn describe(&self) -> (&'static str, String) {
		("VirtualScanNode", self.source.clone())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
