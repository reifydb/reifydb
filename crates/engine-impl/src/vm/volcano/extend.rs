// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout, names::NameLookup},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_model::{
	error::diagnostic::query::extend_duplicate_column,
	interface::resolved::object::{ObjectColumns, ResolvedObject},
	internal_error,
};
use reifydb_rql_evaluate::tree::row::{RowExpr, overlay_row};
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment, value::value_type::field::FieldType};
use tracing::instrument;

use crate::vm::volcano::{
	compile::Mode,
	map::{ExpressionBinder, Projection, ProjectionBinder, no_input_source, resolve_enums, unbound_column},
	query::{Next, QueryContext, QueryNode, pull},
	udf::UdfEvalNode,
};

pub(crate) struct ExtendNode {
	input: Box<dyn QueryNode>,
	projections: Vec<Projection>,
	kept: usize,
	unbound: Option<ValueError>,
	context: Arc<QueryContext>,
	layout: RowLayout,
}

impl ExtendNode {
	#[instrument(name = "volcano::extend::compile", level = "trace", skip_all)]
	pub fn new(
		input: Box<dyn QueryNode>,
		mut expressions: Vec<Expression>,
		source: Option<ResolvedObject>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
		mode: Mode<'_>,
	) -> Result<Self, ValueError> {
		let written = list_labels(&expressions);
		let source = source.as_ref();
		resolve_enums(&mut expressions, source, &context, rx)?;
		let (input, expressions, udf_names) =
			UdfEvalNode::wrap_if_needed(input, &expressions, &context, rx, mode)?;
		let input_layout = input.layout();
		let mut binder = ExtendBinder::new(input_layout, &context);
		binder.bind_all(&expressions)?;
		binder.refuse_duplicates(&expressions, &written);
		let bound = binder.finish(&udf_names);
		let node = Self {
			input,
			projections: bound.projections,
			kept: bound.kept,
			unbound: bound.unbound,
			context,
			layout: bound.layout,
		};
		Ok(node)
	}
}

struct ExtendBinder<'a> {
	context: &'a QueryContext,
	target: Option<ObjectColumns<'a>>,
	kept: usize,
	readable: RowLayout,
	input_count: usize,
	readable_count: usize,
	binder: ProjectionBinder,
}

struct BoundExtend {
	projections: Vec<Projection>,
	kept: usize,
	unbound: Option<ValueError>,
	layout: RowLayout,
}

impl<'a> ExtendBinder<'a> {
	fn new(input: &RowLayout, context: &'a QueryContext) -> Self {
		let kept = overlay_len(input);
		let mut readable = list_user_columns(input);
		let input_count = readable.len();
		readable.extend(input.columns().iter().filter(|column| column.name.starts_with('#')).cloned());
		let readable_count = readable.len();
		let binder = ProjectionBinder::default();
		Self {
			context,
			target: context.source.as_ref().map(ResolvedObject::lookup),
			kept,
			readable: RowLayout::new(readable),
			input_count,
			readable_count,
			binder,
		}
	}

	fn bind_all(&mut self, expressions: &[Expression]) -> Result<(), ValueError> {
		for expression in expressions {
			self.bind(expression)?;
		}
		Ok(())
	}

	fn bind(&mut self, expression: &Expression) -> Result<(), ValueError> {
		let slot = self.next_slot()?;
		let (name, field_type) = self.bind_column(expression);
		let column = LayoutColumn {
			name,
			field_type,
			slot,
		};
		self.readable.insert(self.readable.columns().len(), column);
		Ok(())
	}

	fn next_slot(&self) -> Result<RowSlot, ValueError> {
		let index = self.kept + self.readable.columns().len() - self.readable_count;
		Ok(RowSlot::Overlay(RowOverlayIndex::try_from(index)?))
	}

	fn bind_column(&mut self, expression: &Expression) -> (String, FieldType) {
		if self.binder.unbound.is_some() {
			return unbound_column(expression);
		}
		self.binder.bind(expression, &self.readable, self.target.as_ref(), self.context)
	}

	fn refuse_duplicates(&mut self, expressions: &[Expression], written: &[Fragment]) {
		if self.binder.unbound.is_some() {
			return;
		}
		let existing = self.list_input_names();
		let added = list_labels(expressions);
		let duplicate = find_duplicate_column(&existing, &added, written);
		self.binder.unbound = duplicate;
	}

	fn list_input_names(&self) -> Vec<Fragment> {
		let mut names = Vec::with_capacity(self.input_count);
		for column in &self.readable.columns()[..self.input_count] {
			names.push(Fragment::internal(&column.name));
			let enumeration =
				column.name.strip_suffix("_tag").filter(|_| column.field_type.sumtype.is_some());
			names.extend(enumeration.map(Fragment::internal));
		}
		names
	}

	fn finish(self, udf_names: &[String]) -> BoundExtend {
		let (readable, added) = self.readable.columns().split_at(self.readable_count);
		let (input, hidden) = readable.split_at(self.input_count);
		let udf_names = NameLookup::new(udf_names.iter().map(String::as_str));
		let columns = input
			.iter()
			.filter(|column| !udf_names.contains(&column.name))
			.chain(added)
			.chain(hidden)
			.cloned()
			.collect();
		BoundExtend {
			projections: self.binder.projections,
			kept: self.kept,
			unbound: self.binder.unbound,
			layout: RowLayout::new(columns),
		}
	}
}

fn list_labels(expressions: &[Expression]) -> Vec<Fragment> {
	expressions.iter().map(display_label).collect()
}

fn list_user_columns(layout: &RowLayout) -> Vec<LayoutColumn> {
	layout.user_columns().cloned().collect()
}

impl QueryNode for ExtendNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::extend::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = pull!(self.input.next(rx, ctx)) else {
			return Ok(Next::Done);
		};
		let kept = kept_row(row, self.kept)?;
		let extended = self.extend_row(kept)?;
		let extended = Some(extended);
		Ok(extended.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("ExtendNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}

impl ExtendNode {
	fn extend_row(&self, kept: Row) -> Result<Row, ValueError> {
		let mut current = kept;
		current.reserve_overlay(self.projections.len());
		let mut growing = self.context.symbols.memory().growing();
		growing.add_row(&current)?;
		for projection in &self.projections {
			let value = projection.eval(&current, &self.context, false)?;
			growing.add(&value)?;
			current.push_overlay(value);
		}
		Ok(current)
	}
}

pub(crate) fn overlay_len(layout: &RowLayout) -> usize {
	layout.columns()
		.iter()
		.filter_map(|column| match column.slot {
			RowSlot::Overlay(index) => Some(usize::from(index) + 1),
			RowSlot::Base {
				..
			}
			| RowSlot::Header {
				..
			} => None,
		})
		.max()
		.unwrap_or(0)
}

pub(crate) fn kept_row(mut row: Row, kept: usize) -> Result<Row, ValueError> {
	if row.overlay().len() < kept {
		return Err(internal_error!(
			"input row holds {} overlay values, its layout addresses {}",
			row.overlay().len(),
			kept
		));
	}
	row.truncate_overlay(kept);
	Ok(row)
}

pub(crate) struct ExtendWithoutInputNode {
	exprs: Vec<RowExpr>,
	source: Row,
	unbound: Option<ValueError>,
	done: bool,
	context: Arc<QueryContext>,
	layout: RowLayout,
}

impl ExtendWithoutInputNode {
	#[instrument(name = "volcano::extend::noinput::compile", level = "trace", skip_all)]
	pub fn new(
		expressions: Vec<Expression>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let written = list_labels(&expressions);
		let (expressions, source_layout, source) = no_input_source(&expressions, &context, rx)?;
		let mut binder = ExpressionBinder::default();
		binder.bind_all(&expressions, &source_layout, &context);
		let unbound = refuse_duplicate_labels(binder.unbound, &expressions, &written);
		let layout = RowLayout::overlay(binder.columns)?;
		let node = Self {
			exprs: binder.exprs,
			source,
			unbound,
			done: false,
			context,
			layout,
		};
		Ok(node)
	}
}

fn refuse_duplicate_labels(
	unbound: Option<ValueError>,
	expressions: &[Expression],
	written: &[Fragment],
) -> Option<ValueError> {
	if unbound.is_some() {
		return unbound;
	}
	let added = list_labels(expressions);
	let existing = Vec::new();
	find_duplicate_column(&existing, &added, written)
}

impl QueryNode for ExtendWithoutInputNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::extend::noinput::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		if self.done {
			return Ok(Next::Done);
		}
		self.done = true;
		let evaluated = self.exprs.iter().map(|expr| expr.eval(&self.source, &self.context.statement));
		let values = self.context.symbols.memory().collect(self.exprs.len(), evaluated)?;
		Ok(Next::Row(overlay_row(values)))
	}

	fn describe(&self) -> (&'static str, String) {
		("ExtendWithoutInputNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

fn find_duplicate_column(existing: &[Fragment], added: &[Fragment], written: &[Fragment]) -> Option<ValueError> {
	let mut seen: HashSet<&str> = existing.iter().map(Fragment::text).collect();
	for (index, name) in added.iter().enumerate() {
		if !seen.insert(name.text()) {
			return Some(error!(extend_duplicate_column(written[index].clone(), name.text())));
		}
	}
	None
}
