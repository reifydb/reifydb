// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_core::{
	error::diagnostic::query,
	sort::SortKey,
	value::{
		batch::{combine::concat, select::take_rows, size::data_size},
		column::headers::ColumnHeaders,
	},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error,
	error::ValueError,
	reifydb_assertions,
	value::{
		column_view::ColumnView,
		system_columns::{is_system_field, resolve_column},
	},
};
use tracing::instrument;

use crate::vm::volcano::{
	query::{QueryContext, QueryNode, charge_query_memory_bytes, ensure_sort_key_orderable},
	rank::{enum_name_ranks, rank_rows},
};

pub(crate) struct SortNode {
	input: Box<dyn QueryNode>,
	by: Vec<SortKey>,
	initialized: Option<()>,
}

impl SortNode {
	pub(crate) fn new(input: Box<dyn QueryNode>, by: Vec<SortKey>) -> Self {
		Self {
			input,
			by,
			initialized: None,
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::sort::collect")]
	fn collect_input<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		let mut batches = Vec::new();
		let mut charged = 0usize;
		let mut total = 0usize;

		while let Some(batch) = self.input.next(rx, ctx)? {
			total += data_size(&batch)?;
			charge_query_memory_bytes(&ctx.memory, &mut charged, total)?;
			batches.push(batch);
		}

		if batches.is_empty() {
			return Ok(None);
		}
		Ok(Some(concat(&batches)?))
	}
}

impl QueryNode for SortNode {
	#[instrument(level = "trace", skip_all, name = "volcano::sort::initialize")]
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError> {
		self.input.initialize(rx, ctx)?;
		self.initialized = Some(());
		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::sort::next")]
	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		reifydb_assertions! {
			assert!(self.initialized.is_some(), "SortNode::next() called before initialize()");
		}

		let columns_opt = self.collect_input(rx, ctx)?;

		let columns = match columns_opt {
			Some(f) => f,
			None => return Ok(None),
		};

		let ranked = enum_name_ranks(&columns, &ctx.services, rx)?;
		let indices = self.sort_indices(&ranked)?;
		Ok(Some(Self::permute(&columns, &indices)?))
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		self.input.headers()
	}
}

impl SortNode {
	fn sort_indices(&self, input: &RecordBatch) -> Result<Vec<usize>, ValueError> {
		let key_refs = self
			.by
			.iter()
			.map(|key| {
				let index = resolve_column(&input, key.column.fragment())
					.ok_or_else(|| error!(query::column_not_found(key.column.clone())))?;
				let view =
					ColumnView::try_from((input.column(index), input.schema_ref().field(index)))?;
				if !is_system_field(view.field) {
					ensure_sort_key_orderable(key, &view)?;
				}
				Ok::<_, ValueError>((view, key.direction.clone()))
			})
			.collect::<Result<Vec<_>, ValueError>>()?;

		rank_rows(&key_refs, input.num_rows(), None)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::sort::permute")]
	fn permute(input: &RecordBatch, indices: &[usize]) -> Result<RecordBatch, ValueError> {
		take_rows(input, indices)
	}
}
