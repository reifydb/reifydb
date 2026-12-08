// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	error::diagnostic::query::extend_duplicate_column,
	expression::{Expression, name::display_label},
	interface::resolved::object::ResolvedObject,
	internal_error,
};
use reifydb_evaluate::tree::row::{RowExpr, overlay_row};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};
use tracing::instrument;

use crate::vm::volcano::{
	map::{Projection, bind_named, no_input_source, resolve_enums, unbound_column, write_target},
	query::{QueryContext, QueryNode, eval_context_from_query},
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
	) -> Result<Self, ValueError> {
		let written: Vec<Fragment> = expressions.iter().map(display_label).collect();
		resolve_enums(&mut expressions, source.as_ref(), &context, rx)?;
		let (input, expressions, udf_names) = UdfEvalNode::wrap_if_needed(input, &expressions, &context, rx)?;
		let input_layout = input.layout();
		let kept = overlay_len(input_layout);
		let input_user: Vec<LayoutColumn> = input_layout.user_columns().cloned().collect();
		let existing: Vec<Fragment> = input_user.iter().flat_map(names).collect();
		let new_names: Vec<Fragment> = expressions.iter().map(display_label).collect();
		let mut visible = input_user.clone();
		let mut added = Vec::with_capacity(expressions.len());
		let mut projections = Vec::with_capacity(expressions.len());
		let mut unbound = None;
		for (index, expression) in expressions.into_iter().enumerate() {
			let slot = RowSlot::Overlay(RowOverlayIndex::try_from(kept + index)?);
			let (name, field_type) = match unbound.is_some() {
				true => unbound_column(&expression),
				false => {
					let target = write_target(&expression, context.source.as_ref());
					match Projection::bind(
						&expression,
						&RowLayout::new(visible.clone()),
						target,
						&context,
					) {
						Ok(projection) => {
							let column = (
								projection.name().to_string(),
								projection.field_type().clone(),
							);
							projections.push(projection);
							column
						}
						Err(error) => {
							unbound = Some(error);
							unbound_column(&expression)
						}
					}
				}
			};
			let column = LayoutColumn {
				name,
				field_type,
				slot,
			};
			visible.push(column.clone());
			added.push(column);
		}
		if unbound.is_none() {
			unbound = reject_duplicate_columns(&existing, &new_names, &written).err();
		}
		let mut columns: Vec<LayoutColumn> =
			input_user.into_iter().filter(|column| !udf_names.contains(&column.name)).collect();
		columns.extend(added);
		columns.extend(input_layout.columns().iter().filter(|column| column.name.starts_with('#')).cloned());
		Ok(Self {
			input,
			projections,
			kept,
			unbound,
			context,
			layout: RowLayout::new(columns),
		})
	}
}

impl QueryNode for ExtendNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::extend::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = self.input.next(rx, ctx)? else {
			return Ok(None);
		};
		let mut current = kept_row(row, self.kept)?;
		for projection in &self.projections {
			let value = projection.eval(&current, &self.context, false)?;
			let (bases, mut overlay) = current.into_parts();
			overlay.push(value);
			current = Row::new(bases, overlay);
		}
		Ok(Some(current))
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

pub(crate) fn kept_row(row: Row, kept: usize) -> Result<Row, ValueError> {
	let (bases, mut overlay) = row.into_parts();
	if overlay.len() < kept {
		return Err(internal_error!(
			"input row holds {} overlay values, its layout addresses {}",
			overlay.len(),
			kept
		));
	}
	overlay.truncate(kept);
	Ok(Row::new(bases, overlay))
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
		let written: Vec<Fragment> = expressions.iter().map(display_label).collect();
		let (expressions, source_layout, source) = no_input_source(&expressions, &context, rx)?;
		let session = eval_context_from_query(&context);
		let bind_ctx = session.with_eval_empty();
		let mut exprs = Vec::with_capacity(expressions.len());
		let mut columns = Vec::with_capacity(expressions.len());
		let mut unbound = None;
		for expression in &expressions {
			if unbound.is_some() {
				columns.push(unbound_column(expression));
				continue;
			}
			match bind_named(expression, &source_layout, &bind_ctx) {
				Ok((expr, column)) => {
					columns.push(column);
					exprs.push(expr);
				}
				Err(error) => {
					columns.push(unbound_column(expression));
					unbound = Some(error);
				}
			}
		}
		if unbound.is_none() {
			let new_names: Vec<Fragment> = expressions.iter().map(display_label).collect();
			unbound = reject_duplicate_columns(&[], &new_names, &written).err();
		}
		Ok(Self {
			layout: RowLayout::overlay(columns)?,
			exprs,
			source,
			unbound,
			done: false,
			context,
		})
	}
}

impl QueryNode for ExtendWithoutInputNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::extend::noinput::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		if self.done {
			return Ok(None);
		}
		self.done = true;
		let values = self
			.exprs
			.iter()
			.map(|expr| expr.eval(&self.source, &self.context.statement))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Some(overlay_row(values)))
	}
}

fn names(column: &LayoutColumn) -> Vec<Fragment> {
	let mut names = vec![Fragment::internal(&column.name)];
	if let Some(name) = column.name.strip_suffix("_tag").filter(|_| column.field_type.sumtype.is_some()) {
		names.push(Fragment::internal(name));
	}
	names
}

fn reject_duplicate_columns(
	existing: &[Fragment],
	new_names: &[Fragment],
	written: &[Fragment],
) -> Result<(), ValueError> {
	for (index, name) in new_names.iter().enumerate() {
		if existing.iter().chain(&new_names[..index]).any(|other| other.text() == name.text()) {
			return_error!(extend_duplicate_column(written[index].clone(), name.text()));
		}
	}
	Ok(())
}
