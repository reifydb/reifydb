// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::{EncodedBytes, read_fingerprint},
	shape::RowShape,
};
use reifydb_core::{
	interface::{
		catalog::{dictionary::Dictionary, storage::StorageId},
		resolved::object::ResolvedObject,
	},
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
		build_headers_and_storage_types, empty_lookup, get_object_id, guard_source_read, last_row_number,
		lookup_dictionaries, lookup_system_columns, storage_columns, with_commit_versions,
	},
};

pub(crate) struct RowRangeScanNode {
	source: ResolvedObject,
	end: u64,
	context: Option<Arc<QueryContext>>,
	headers: ColumnHeaders,
	system_columns: Vec<SystemColumn>,
	dictionaries: Vec<Option<(Dictionary, ValueType)>>,
	shape: Option<RowShape>,
	current_row: u64,
	exhausted: bool,
	emitted: bool,
}

impl RowRangeScanNode {
	pub fn new(
		source: ResolvedObject,
		start: u64,
		end: u64,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		let system_columns = lookup_system_columns(&source);
		let (headers, _) = build_headers_and_storage_types(&source, &system_columns)?;

		Ok(Self {
			source,
			end,
			context: Some(context),
			headers,
			system_columns,
			dictionaries: Vec::new(),
			shape: None,
			current_row: start,
			exhausted: false,
			emitted: false,
		})
	}

	fn finish(&mut self) -> Result<Option<RecordBatch>, ValueError> {
		if self.emitted {
			return Ok(None);
		}
		self.emitted = true;
		Ok(Some(empty_lookup(&self.source, &self.system_columns)?))
	}

	fn get_or_load_shape(&mut self, rx: &mut Transaction, first: &EncodedBytes) -> Result<RowShape, ValueError> {
		if let Some(shape) = &self.shape {
			return Ok(shape.clone());
		}

		let fingerprint = read_fingerprint(first);

		let stored_ctx = self.context.as_ref().expect("RowRangeScanNode context not set");
		let shape =
			stored_ctx.services.catalog.get_or_load_row_shape(fingerprint, rx)?.ok_or_else(|| {
				internal_error!("RowShape with fingerprint {:?} not found", fingerprint)
			})?;

		self.shape = Some(shape.clone());

		Ok(shape)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::range::fetch")]
	fn fetch_batch<'a>(
		&self,
		rx: &mut Transaction<'a>,
		object_id: StorageId,
		start: u64,
		end: u64,
	) -> Result<(Vec<EncodedBytes>, Vec<RowNumber>, Vec<u64>), ValueError> {
		let mut batch = Vec::new();
		let mut found_row_numbers = Vec::new();
		let mut commit_versions = Vec::new();

		for row_num in start..=end {
			let encoded_key = RowKey::new(object_id, RowNumber(row_num));

			if let Some(multi_values) = rx.get(&[encoded_key.clone().into()])?.pop().flatten() {
				batch.push(multi_values.bytes);
				found_row_numbers.push(RowNumber(row_num));
				commit_versions.push(multi_values.version.0);
			}
		}

		Ok((batch, found_row_numbers, commit_versions))
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::range::append_rows")]
	fn append_batch<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		columns: RecordBatch,
		bytes_vec: Vec<EncodedBytes>,
		row_numbers: Vec<RowNumber>,
	) -> Result<RecordBatch, ValueError> {
		let shape = self.get_or_load_shape(rx, &bytes_vec[0])?;
		append_rows(columns, &shape, bytes_vec, row_numbers)
	}
}

impl QueryNode for RowRangeScanNode {
	#[instrument(name = "volcano::scan::range::initialize", level = "trace", skip_all)]
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError> {
		guard_source_read(&self.source, rx, ctx)?;
		self.dictionaries = lookup_dictionaries(&self.source, rx, ctx)?;
		match last_row_number(rx, get_object_id(&self.source)?)? {
			Some(last) => self.end = self.end.min(last),
			None => self.exhausted = true,
		}
		Ok(())
	}

	#[instrument(name = "volcano::scan::range::next", level = "trace", skip_all)]
	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		_ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		let stored_ctx = self.context.as_ref().unwrap();
		let batch_size = stored_ctx.batch_size as usize;

		let (batch, found_row_numbers, commit_versions) = loop {
			if self.exhausted || self.current_row > self.end {
				return self.finish();
			}

			let object_id = get_object_id(&self.source)?;

			let batch_end = self.current_row.saturating_add(batch_size as u64 - 1).min(self.end);
			let fetched = self.fetch_batch(rx, object_id, self.current_row, batch_end)?;

			match batch_end.checked_add(1) {
				Some(next_row) if next_row <= self.end => self.current_row = next_row,
				_ => self.exhausted = true,
			}

			if !fetched.0.is_empty() {
				break fetched;
			}
		};

		let columns = storage_columns(&self.source, &self.dictionaries)?;
		let columns = self.append_batch(rx, columns, batch, found_row_numbers)?;
		let columns = decode_dictionary_columns(columns, &self.dictionaries, rx)?;

		self.emitted = true;
		Ok(Some(with_commit_versions(columns, &self.system_columns, commit_versions)?))
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		Some(self.headers.clone())
	}
}
