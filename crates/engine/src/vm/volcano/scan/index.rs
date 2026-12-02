// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::{key::encoded::EncodedKey, row::shape::RowShape};
use reifydb_core::{
	interface::catalog::{id::index::IndexId, table::Table},
	value::column::headers::ColumnHeaders,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, reifydb_assertions, value::value_type::ValueType};
use tracing::instrument;

use crate::vm::volcano::query::{QueryContext, QueryNode};

pub(crate) struct IndexScanNode {
	_table: Table, // FIXME needs to work with different sources
	_index_id: IndexId,
	#[cfg_attr(not(reifydb_assertions), allow(dead_code))]
	context: Option<Arc<QueryContext>>,
	headers: ColumnHeaders,
	_storage_types: Vec<ValueType>,
	_shape: Option<RowShape>,
	_last_key: Option<EncodedKey>,
	_exhausted: bool,
}

impl IndexScanNode {
	pub fn new(table: Table, index_id: IndexId, context: Arc<QueryContext>) -> Result<Self, ValueError> {
		let storage_types = table.columns.iter().map(|c| c.constraint.get_type()).collect::<Vec<_>>();

		let headers = ColumnHeaders {
			columns: table.columns.iter().map(|col| Fragment::internal(&col.name)).collect(),
		};

		Ok(Self {
			_table: table,
			_index_id: index_id,
			context: Some(context),
			headers,
			_storage_types: storage_types,
			_shape: None,
			_last_key: None,
			_exhausted: false,
		})
	}
}

impl QueryNode for IndexScanNode {
	#[instrument(level = "trace", skip_all, name = "volcano::scan::index::initialize")]
	fn initialize<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &QueryContext) -> Result<(), ValueError> {
		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::index::next")]
	fn next<'a>(
		&mut self,
		_rx: &mut Transaction<'a>,
		_ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		reifydb_assertions! {
			assert!(self.context.is_some(), "IndexScanNode::next() called before initialize()");
		}
		unimplemented!()
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		Some(self.headers.clone())
	}
}
