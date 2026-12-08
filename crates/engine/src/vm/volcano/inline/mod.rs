// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod enum_param;
pub(crate) mod infer;
pub(crate) mod sumtype;

use std::{collections::HashMap, mem, sync::Arc, vec::IntoIter};

use arrow_array::RecordBatch;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	expression::AliasExpression,
	interface::{catalog::sumtype::SumType, resolved::object::ResolvedObject},
	value::{batch::empty_batch, column::headers::ColumnHeaders},
};
use reifydb_routine_abi::value_call::split_batch;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, value::sumtype::SumTypeId};
use tracing::instrument;

use crate::vm::volcano::{
	inline::{
		enum_param::{enum_name_write, expand_enum_name, take_flat_fields},
		sumtype::{
			expand_enum_param, expand_sumtype_none, reject_variant_column_clashes, resolve_series_tag_name,
			rows_need_sumtype_expansion,
		},
	},
	query::{QueryContext, QueryNode},
};

pub(crate) struct InlineDataNode {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

pub(crate) struct InlineRows {
	rows: Vec<Vec<AliasExpression>>,
	headers: Option<ColumnHeaders>,
	context: Option<Arc<QueryContext>>,
	series_tag: Option<SumType>,
}

impl InlineDataNode {
	#[instrument(level = "trace", skip_all, name = "volcano::inline::compile")]
	pub fn new(
		rows: Vec<Vec<AliasExpression>>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let mut inline = InlineRows::new(rows, context);
		inline.load_series_tag(rx)?;
		inline.expand_sumtype_constructors(rx)?;
		let (layout, rows) = split_batch(&inline.batch()?)?;
		Ok(Self {
			layout,
			rows: rows.into_iter(),
		})
	}
}

impl InlineRows {
	fn new(rows: Vec<Vec<AliasExpression>>, context: Arc<QueryContext>) -> Self {
		let cloned_context = context.clone();
		let headers = cloned_context.source.as_ref().map(|source| {
			let mut layout = Self::create_columns_layout_from_source(source);
			if Self::series_tag_id(source).is_some()
				&& !layout.columns.iter().any(|c| c.text() == "tag")
				&& rows.iter().flatten().any(|alias| alias.alias.0.text() == "tag")
			{
				layout.columns.push(Fragment::internal("tag"));
			}
			layout
		});

		Self {
			rows,
			headers,
			context: Some(context),
			series_tag: None,
		}
	}

	fn batch(&self) -> Result<RecordBatch, ValueError> {
		let Some(ctx) = self.context.as_ref() else {
			return Ok(empty_batch());
		};
		if self.rows.is_empty() {
			return Ok(empty_batch());
		}
		match self.headers.is_some() {
			true => self.source_batch(ctx),
			false => self.infer_namespace_batch(ctx),
		}
	}

	fn create_columns_layout_from_source(source: &ResolvedObject) -> ColumnHeaders {
		ColumnHeaders {
			columns: source.columns().iter().map(|col| Fragment::internal(&col.name)).collect(),
		}
	}

	fn series_tag_id(source: &ResolvedObject) -> Option<SumTypeId> {
		match source {
			ResolvedObject::Series(series) => series.def().tag,
			_ => None,
		}
	}

	fn load_series_tag<'a>(&mut self, txn: &mut Transaction<'a>) -> Result<(), ValueError> {
		let Some(ctx) = self.context.as_ref() else {
			return Ok(());
		};
		if let Some(tag_id) = ctx.source.as_ref().and_then(Self::series_tag_id) {
			self.series_tag = Some(ctx.services.catalog.get_sumtype(txn, tag_id)?);
		}
		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::expand_sumtypes")]
	fn expand_sumtype_constructors<'a>(&mut self, txn: &mut Transaction<'a>) -> Result<(), ValueError> {
		let Some(ctx) = self.context.as_ref().cloned() else {
			return Ok(());
		};
		if !rows_need_sumtype_expansion(&self.rows) {
			return Ok(());
		}
		for row in &mut self.rows {
			let (original, mut fields) = take_flat_fields(
				&ctx,
				txn,
				ctx.source.as_ref(),
				mem::take(row),
				|alias: &AliasExpression| Some(alias),
				|alias| alias,
			)?;
			let mut expanded = Vec::with_capacity(original.len());
			let mut written = Vec::with_capacity(original.len());
			for alias_expr in original {
				let name = alias_expr.alias.0.clone();
				if let Some(sumtype) = self.series_tag.as_ref()
					&& alias_expr.alias.0.text() == "tag"
				{
					expanded.push(resolve_series_tag_name(&ctx, txn, sumtype, alias_expr)?);
					written.push(name);
					continue;
				}
				if let Some((id, enum_name)) = enum_name_write(&ctx, ctx.source.as_ref(), &alias_expr)?
				{
					let fields = fields.remove(name.text()).unwrap_or_default();
					expand_enum_name(
						&ctx,
						txn,
						ctx.source.as_ref().expect("an enum column has a source"),
						id,
						enum_name,
						alias_expr,
						fields,
						&mut expanded,
						&mut HashMap::new(),
					)?;
					written.resize(expanded.len(), name);
					continue;
				}
				let mut marks = HashMap::new();
				if let Some(alias_expr) = expand_enum_param(
					&ctx,
					txn,
					ctx.source.as_ref(),
					alias_expr,
					&mut expanded,
					&mut marks,
				)? {
					expand_sumtype_none(
						&ctx,
						txn,
						ctx.source.as_ref(),
						alias_expr,
						&mut expanded,
						&mut marks,
					)?;
				}
				written.resize(expanded.len(), name);
			}
			let names: Vec<Fragment> = expanded.iter().map(|alias| alias.alias.0.clone()).collect();
			reject_variant_column_clashes(&names, &written)?;
			*row = expanded;
		}
		Ok(())
	}
}

impl QueryNode for InlineDataNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::inline::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Ok(self.rows.next())
	}
}
