// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout, names::NameLookup},
	view::{RowOverlayIndex, RowSlot},
};
use reifydb_model::{interface::resolved::object::ResolvedObject, internal_error};
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{sumtype::SumTypeId, system_columns::SystemColumn, value_type::ValueType},
};
use tracing::instrument;

use crate::vm::volcano::{
	compile::Mode,
	extend::{kept_row, overlay_len},
	inline::{
		enum_param::take_flat_fields,
		sumtype::{expand_aliases, expand_sumtype_assignment},
	},
	layout::forwarded,
	map::{Projection, ProjectionBinder, resolve_enums},
	query::{Next, QueryContext, QueryNode, pull},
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
		expressions: Vec<Expression>,
		forward: &[SystemColumn],
		source: Option<ResolvedObject>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
		mode: Mode<'_>,
	) -> Result<Self, ValueError> {
		let source = source.as_ref();
		let (mut expressions, tag_marks) = expand_sumtypes(expressions, source, &context, rx)?;
		resolve_enums(&mut expressions, source, &context, rx)?;
		let (input, expressions, udf_names) =
			UdfEvalNode::wrap_if_needed(input, &expressions, &context, rx, mode)?;
		let input_layout = input.layout();
		let mut bound = bind_patches(&expressions, input_layout, &context)?;
		let names = PatchNames {
			udf_names: &udf_names,
			tag_marks: &tag_marks,
			forward,
		};
		let layout = bound.build_layout(input_layout, &names);
		let node = Self {
			input,
			projections: bound.binder.projections,
			kept: bound.kept,
			unbound: bound.binder.unbound,
			context,
			layout,
		};
		Ok(node)
	}
}

fn expand_sumtypes(
	expressions: Vec<Expression>,
	source: Option<&ResolvedObject>,
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<(Vec<Expression>, HashMap<String, SumTypeId>), ValueError> {
	let mut tag_marks: HashMap<String, SumTypeId> = HashMap::new();
	let Some(target) = context.source.as_ref().or(source) else {
		return Ok((expressions, tag_marks));
	};
	let target = target.lookup();
	let (flat, mut fields) = take_flat_fields(
		context,
		rx,
		Some(&target),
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
	let (expanded, _) = expand_aliases(flat, |alias_expr, expanded| {
		expand_sumtype_assignment(context, rx, &target, alias_expr, expanded, &mut tag_marks, &mut fields)
	})?;
	Ok((expanded, tag_marks))
}

struct PatchNames<'a> {
	udf_names: &'a [String],
	tag_marks: &'a HashMap<String, SumTypeId>,
	forward: &'a [SystemColumn],
}

struct BoundPatches {
	binder: ProjectionBinder,
	kept: usize,
	patched: Vec<(String, LayoutColumn)>,
}

fn bind_patches(
	expressions: &[Expression],
	layout: &RowLayout,
	context: &QueryContext,
) -> Result<BoundPatches, ValueError> {
	let kept = overlay_len(layout);
	let target = context.source.as_ref().map(ResolvedObject::lookup);
	let mut binder = ProjectionBinder::default();
	let mut patched = Vec::with_capacity(expressions.len());
	for (index, expression) in expressions.iter().enumerate() {
		let label = display_label(expression).text().to_string();
		let slot = RowSlot::Overlay(RowOverlayIndex::try_from(kept + index)?);
		let (name, field_type) = binder.bind(expression, layout, target.as_ref(), context);
		patched.push((
			label,
			LayoutColumn {
				name,
				field_type,
				slot,
			},
		));
	}
	Ok(BoundPatches {
		binder,
		kept,
		patched,
	})
}

impl BoundPatches {
	fn build_layout(&mut self, input: &RowLayout, names: &PatchNames<'_>) -> RowLayout {
		let mut columns = self.merge_columns(input, names.udf_names);
		self.mark_tags(&mut columns, names.tag_marks);
		add_forwarded(&mut columns, input, names.forward);
		RowLayout::new(columns)
	}

	fn merge_columns(&self, input: &RowLayout, udf_names: &[String]) -> Vec<LayoutColumn> {
		let udf_names = NameLookup::new(udf_names.iter().map(String::as_str));
		let patches = NameLookup::new(self.patched.iter().map(|(label, _)| label.as_str()));
		let mut columns: Vec<LayoutColumn> = Vec::new();
		for column in input.user_columns().filter(|column| !udf_names.contains(&column.name)) {
			match patches.first(&column.name).map(|index| &self.patched[index]) {
				Some((_, patch)) => columns.push(patch.clone()),
				None => columns.push(column.clone()),
			}
		}
		let mut taken: HashSet<String> = columns.iter().map(|column| column.name.clone()).collect();
		for (label, patch) in &self.patched {
			if !taken.contains(label) {
				taken.insert(patch.name.clone());
				columns.push(patch.clone());
			}
		}
		columns
	}

	fn mark_tags(&mut self, columns: &mut [LayoutColumn], tag_marks: &HashMap<String, SumTypeId>) {
		for column in columns {
			let Some(id) = tag_marks.get(&column.name) else {
				continue;
			};
			if column.field_type.value_type == ValueType::Any {
				column.field_type.value_type = ValueType::Uint8;
			}
			if column.field_type.value_type != ValueType::Uint8 {
				let error = internal_error!("sumtype tag column {} is not uint8", column.name);
				self.binder.unbound.get_or_insert(error);
				continue;
			}
			column.field_type.sumtype = Some(*id);
		}
	}
}

fn add_forwarded(columns: &mut Vec<LayoutColumn>, input: &RowLayout, forward: &[SystemColumn]) {
	columns.extend(input.columns().iter().filter(|column| forwarded(&column.name, forward)).cloned());
}

impl QueryNode for PatchNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::patch::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = pull!(self.input.next(rx, ctx)) else {
			return Ok(Next::Done);
		};
		let mut values = Vec::with_capacity(self.projections.len());
		let mut growing = self.context.symbols.memory().growing();
		growing.add_row(&row)?;
		for projection in &self.projections {
			let value = projection.eval(&row, &self.context, true)?;
			growing.add(&value)?;
			values.push(value);
		}
		let mut row = kept_row(row, self.kept)?;
		row.extend_overlay(values);
		Ok(Next::Row(row))
	}

	fn describe(&self) -> (&'static str, String) {
		("PatchNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}
