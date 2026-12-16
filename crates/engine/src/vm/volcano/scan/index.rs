// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::interface::catalog::{id::index::IndexId, table::Table};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::value_type::{ValueType, field::FieldType},
};
use tracing::instrument;

use crate::vm::volcano::query::{QueryContext, QueryNode};

pub(crate) struct IndexScanNode {
	_table: Table, // FIXME needs to work with different sources
	_index_id: IndexId,
	_context: Arc<QueryContext>,
	layout: RowLayout,
	_storage_types: Vec<ValueType>,
	_last_key: Option<EncodedKey>,
	_exhausted: bool,
}

impl IndexScanNode {
	pub fn new(table: Table, index_id: IndexId, context: Arc<QueryContext>) -> Result<Self, ValueError> {
		let storage_types = table.columns.iter().map(|c| c.constraint.get_type()).collect::<Vec<_>>();

		let layout = RowLayout::overlay(table.columns.iter().map(|col| {
			(
				col.name.clone(),
				FieldType {
					optional: col.constraint.is_optional(),
					..FieldType::from(col.constraint.get_type())
				},
			)
		}))?;

		Ok(Self {
			_table: table,
			_index_id: index_id,
			_context: context,
			layout,
			_storage_types: storage_types,
			_last_key: None,
			_exhausted: false,
		})
	}
}

impl QueryNode for IndexScanNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::index::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		unimplemented!()
	}

	fn describe(&self) -> (&'static str, String) {
		("IndexScanNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
