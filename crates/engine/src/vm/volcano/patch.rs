// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	expression::{Expression, name::display_label},
	interface::resolved::object::ResolvedObject,
	internal_error,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		sumtype::SumTypeId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use crate::vm::volcano::{
	extend::{kept_row, overlay_len},
	inline::{
		enum_param::take_flat_fields,
		sumtype::{expand_aliases, expand_sumtype_assignment},
	},
	layout::forwarded,
	map::{Projection, resolve_enums, unbound_column, write_target},
	query::{QueryContext, QueryNode},
	udf::UdfEvalNode,
};

pub(crate) struct PatchNode {
	input: Box<dyn QueryNode>,
	projections: Vec<Projection>,
	kept: usize,
	unbound: Option<ValueError>,
	context: Arc<QueryContext>,
	layout: RowLayout,
}

impl PatchNode {
	#[instrument(name = "volcano::patch::compile", level = "trace", skip_all)]
	pub fn new(
		input: Box<dyn QueryNode>,
		mut expressions: Vec<Expression>,
		forward: &[SystemColumn],
		source: Option<ResolvedObject>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let mut tag_marks: HashMap<String, SumTypeId> = HashMap::new();
		if let Some(target) = context.source.as_ref().or(source.as_ref()) {
			let (flat, mut fields) = take_flat_fields(
				&context,
				rx,
				Some(target),
				expressions,
				|expr: &Expression| match expr {
					Expression::Alias(alias_expr) => Some(alias_expr),
					_ => None,
				},
				|expr| match expr {
					Expression::Alias(alias_expr) => alias_expr,
					_ => unreachable!(),
				},
			)?;
			(expressions, _) = expand_aliases(flat, |alias_expr, expanded| {
				expand_sumtype_assignment(
					&context,
					rx,
					target,
					alias_expr,
					expanded,
					&mut tag_marks,
					&mut fields,
				)
			})?;
		}
		resolve_enums(&mut expressions, source.as_ref(), &context, rx)?;
		let (input, expressions, udf_names) = UdfEvalNode::wrap_if_needed(input, &expressions, &context, rx)?;
		let input_layout = input.layout();
		let kept = overlay_len(input_layout);
		let mut projections = Vec::with_capacity(expressions.len());
		let mut patched = Vec::with_capacity(expressions.len());
		let mut unbound = None;
		for (index, expression) in expressions.iter().enumerate() {
			let label = display_label(expression).text().to_string();
			let slot = RowSlot::Overlay(RowOverlayIndex::try_from(kept + index)?);
			let (name, field_type) = match unbound.is_some() {
				true => unbound_column(expression),
				false => {
					let target = write_target(expression, context.source.as_ref());
					match Projection::bind(expression, input_layout, target, &context) {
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
							unbound_column(expression)
						}
					}
				}
			};
			patched.push((
				label,
				LayoutColumn {
					name,
					field_type,
					slot,
				},
			));
		}
		let mut columns: Vec<LayoutColumn> = Vec::new();
		for column in input_layout.user_columns().filter(|column| !udf_names.contains(&column.name)) {
			match patched.iter().find(|(label, _)| *label == column.name) {
				Some((_, patch)) => columns.push(patch.clone()),
				None => columns.push(column.clone()),
			}
		}
		for (label, patch) in &patched {
			if !columns.iter().any(|column| column.name == *label) {
				columns.push(patch.clone());
			}
		}
		for column in &mut columns {
			if let Some(id) = tag_marks.get(&column.name) {
				match mark_tag(&column.name, &column.field_type, *id) {
					Ok(field_type) => column.field_type = field_type,
					Err(error) => {
						unbound.get_or_insert(error);
					}
				}
			}
		}
		columns.extend(input_layout
			.columns()
			.iter()
			.filter(|column| forwarded(&column.name, forward))
			.cloned());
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

fn mark_tag(name: &str, field_type: &FieldType, id: SumTypeId) -> Result<FieldType, ValueError> {
	if field_type.value_type.as_ref().map(ValueType::inner_type) != Some(&ValueType::Uint8) {
		return Err(internal_error!("sumtype tag column {} is not uint8", name));
	}
	Ok(FieldType {
		sumtype: Some(id),
		..field_type.clone()
	})
}

impl QueryNode for PatchNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::patch::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = self.input.next(rx, ctx)? else {
			return Ok(None);
		};
		let mut values = Vec::with_capacity(self.projections.len());
		for projection in &self.projections {
			values.push(projection.eval(&row, &self.context, true)?);
		}
		let (bases, mut overlay) = kept_row(row, self.kept)?.into_parts();
		overlay.extend(values);
		Ok(Some(Row::new(bases, overlay)))
	}
}
