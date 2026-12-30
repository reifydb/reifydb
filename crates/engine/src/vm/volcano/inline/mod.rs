// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod enum_param;
pub(crate) mod infer;
pub(crate) mod sumtype;

use std::{collections::HashMap, mem, sync::Arc, vec::IntoIter};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	interface::{catalog::sumtype::SumType, resolved::object::ResolvedObject},
	value::rows::typed_rows,
};
use reifydb_rql_expression::AliasExpression;
use reifydb_transaction_api::transaction::Transaction;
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
	query::{Next, QueryContext, QueryNode},
};

pub(crate) struct InlineDataNode {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

pub(crate) struct InlineRows {
	rows: Vec<Vec<AliasExpression>>,
	headers: Option<Vec<Fragment>>,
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
		let (layout, rows) = inline.rows()?;
		let rows = rows.into_iter();
		let node = Self {
			layout,
			rows,
		};
		Ok(node)
	}
}

impl InlineRows {
	fn new(rows: Vec<Vec<AliasExpression>>, context: Arc<QueryContext>) -> Self {
		let headers = Self::build_headers(&context, &rows);
		let context = Some(context);

		Self {
			rows,
			headers,
			context,
			series_tag: None,
		}
	}

	fn build_headers(context: &QueryContext, rows: &[Vec<AliasExpression>]) -> Option<Vec<Fragment>> {
		let source = context.source.as_ref()?;
		let mut layout = Self::create_columns_layout_from_source(source);
		if Self::series_tag_id(source).is_some()
			&& !layout.iter().any(|c| c.text() == "tag")
			&& rows.iter().flatten().any(|alias| alias.alias.0.text() == "tag")
		{
			Self::push_tag(&mut layout);
		}
		Some(layout)
	}

	fn push_tag(layout: &mut Vec<Fragment>) {
		layout.push(Fragment::internal("tag"));
	}

	fn rows(&self) -> Result<(RowLayout, Vec<Row>), ValueError> {
		let Some(ctx) = self.context.as_ref() else {
			return typed_rows(Vec::new());
		};
		if self.rows.is_empty() {
			return typed_rows(Vec::new());
		}
		match self.headers.is_some() {
			true => self.source_rows(ctx),
			false => self.infer_namespace_rows(ctx),
		}
	}

	fn create_columns_layout_from_source(source: &ResolvedObject) -> Vec<Fragment> {
		source.columns().iter().map(|col| Fragment::internal(&col.name)).collect()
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
		let source = ctx.source.as_ref().map(ResolvedObject::lookup);
		for row in &mut self.rows {
			let (original, mut fields) = take_flat_fields(
				&ctx,
				txn,
				source.as_ref(),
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
				if let Some((id, enum_name)) = enum_name_write(&ctx, source.as_ref(), &alias_expr)? {
					let fields = fields.remove(name.text()).unwrap_or_default();
					expand_enum_name(
						&ctx,
						txn,
						source.as_ref().expect("an enum column has a source"),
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
					source.as_ref(),
					alias_expr,
					&mut expanded,
					&mut marks,
				)? {
					expand_sumtype_none(
						&ctx,
						txn,
						source.as_ref(),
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
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		Ok(self.rows.next().into())
	}

	fn describe(&self) -> (&'static str, String) {
		("InlineDataNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
