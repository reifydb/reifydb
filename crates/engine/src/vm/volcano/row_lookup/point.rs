// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter, sync::Arc};

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::{EncodedBytes, read_fingerprint},
	shape::RowShape,
};
use reifydb_core::{
	interface::{catalog::dictionary::Dictionary, resolved::object::ResolvedObject},
	internal_error,
	key::row::RowKey,
	value::{batch::encoded::append_rows, column::headers::ColumnHeaders},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{row_number::RowNumber, system_columns::SystemColumn, value_type::ValueType},
};
use tracing::instrument;

use crate::vm::volcano::{
	decode_dictionary_columns,
	query::{QueryContext, QueryNode},
	row_lookup::{
		build_headers_and_storage_types, empty_lookup, get_object_id, guard_source_read, lookup_dictionaries,
		lookup_system_columns, storage_columns, with_commit_versions,
	},
};

pub(crate) struct RowPointLookupNode {
	source: ResolvedObject,
	row_number: u64,
	context: Option<Arc<QueryContext>>,
	headers: ColumnHeaders,
	system_columns: Vec<SystemColumn>,
	dictionaries: Vec<Option<(Dictionary, ValueType)>>,
	shape: Option<RowShape>,
	exhausted: bool,
}

impl RowPointLookupNode {
	pub fn new(source: ResolvedObject, row_number: u64, context: Arc<QueryContext>) -> Result<Self, ValueError> {
		let system_columns = lookup_system_columns(&source);
		let (headers, _) = build_headers_and_storage_types(&source, &system_columns)?;

		Ok(Self {
			source,
			row_number,
			context: Some(context),
			headers,
			system_columns,
			dictionaries: Vec::new(),
			shape: None,
			exhausted: false,
		})
	}

	fn get_or_load_shape(&mut self, rx: &mut Transaction, first: &EncodedBytes) -> Result<RowShape, ValueError> {
		if let Some(shape) = &self.shape {
			return Ok(shape.clone());
		}

		let fingerprint = read_fingerprint(first);

		let stored_ctx = self.context.as_ref().expect("RowPointLookupNode context not set");
		let shape =
			stored_ctx.services.catalog.get_or_load_row_shape(fingerprint, rx)?.ok_or_else(|| {
				internal_error!("RowShape with fingerprint {:?} not found", fingerprint)
			})?;

		self.shape = Some(shape.clone());

		Ok(shape)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::lookup::point::append_rows")]
	fn append_batch<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		columns: RecordBatch,
		bytes: EncodedBytes,
	) -> Result<RecordBatch, ValueError> {
		let shape = self.get_or_load_shape(rx, &bytes)?;
		append_rows(columns, &shape, iter::once(bytes), vec![RowNumber(self.row_number)])
	}
}

impl QueryNode for RowPointLookupNode {
	#[instrument(name = "volcano::lookup::point::initialize", level = "trace", skip_all)]
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError> {
		guard_source_read(&self.source, rx, ctx)?;
		self.dictionaries = lookup_dictionaries(&self.source, rx, ctx)?;
		Ok(())
	}

	#[instrument(name = "volcano::lookup::point::next", level = "trace", skip_all)]
	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		_ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}
		self.exhausted = true;

		let object_id = get_object_id(&self.source)?;
		let encoded_key = RowKey::new(object_id, RowNumber(self.row_number));

		if let Some(multi_values) = rx.get(&[encoded_key.clone().into()])?.pop().flatten() {
			let columns = storage_columns(&self.source, &self.dictionaries)?;
			let columns = self.append_batch(rx, columns, multi_values.bytes)?;
			let columns = decode_dictionary_columns(columns, &self.dictionaries, rx)?;

			Ok(Some(with_commit_versions(columns, &self.system_columns, vec![multi_values.version.0])?))
		} else {
			Ok(Some(empty_lookup(&self.source, &self.system_columns)?))
		}
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		Some(self.headers.clone())
	}
}
