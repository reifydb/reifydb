// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::{
	expression::{Expression, name::display_label},
	interface::{
		evaluate::TargetColumn,
		resolved::{column::ResolvedColumn, object::ResolvedObject},
	},
	value::write::check_digest_write_type,
};
use reifydb_evaluate::{
	expression::{context::EvalContext, eval::cast_value_for_write},
	tree::row::{RowExpr, overlay_row},
};
use reifydb_rql::expression::variant::resolve_enum_equality;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use tracing::instrument;

use crate::vm::volcano::{
	inline::enum_param::enum_operand,
	layout::forwarded,
	query::{QueryContext, QueryNode, eval_context_from_query},
	udf::{UdfEvalNode, evaluate_udfs_no_input},
};

pub(crate) struct Projection {
	fragment: Fragment,
	expr: RowExpr,
	target: Option<TargetColumn>,
	field_type: FieldType,
}

impl Projection {
	pub(crate) fn bind(
		expression: &Expression,
		layout: &RowLayout,
		target: Option<TargetColumn>,
		context: &QueryContext,
	) -> Result<Self, ValueError> {
		let mut session = eval_context_from_query(context);
		session.target = target.clone();
		let expr = RowExpr::bind(expression, layout, &session)?;
		let bound = expr.field_type()?;
		let target = target.filter(|target| {
			let column_type = target.column_type();
			bound.value_type != column_type.value_type || bound.optional != column_type.optional
		});
		let field_type = match &target {
			Some(target) => written_type(&bound, target.column_type()),
			None => bound,
		};
		let fragment = (expression.lazy_fragment())();
		Ok(Self {
			fragment,
			expr,
			target,
			field_type,
		})
	}

	pub(crate) fn name(&self) -> &str {
		self.expr.name()
	}

	pub(crate) fn field_type(&self) -> &FieldType {
		&self.field_type
	}

	pub(crate) fn eval(&self, row: &Row, context: &QueryContext, digest: bool) -> Result<Value, ValueError> {
		let value = self.expr.eval(row, &context.statement)?;
		match &self.target {
			Some(target) => cast_written(value, target, &self.fragment, context, digest),
			None => Ok(value),
		}
	}
}

fn written_type(bound: &FieldType, target: TypeSpec) -> FieldType {
	FieldType {
		optional: bound.optional || target.optional,
		..FieldType::from(target.value_type)
	}
}

fn cast_written(
	value: Value,
	target: &TargetColumn,
	fragment: &Fragment,
	context: &QueryContext,
	digest: bool,
) -> Result<Value, ValueError> {
	let target_spec = target.column_type();
	let target_type = target_spec.value_type.clone();
	let from = value.get_type();
	if digest && !matches!(value, Value::None { .. }) {
		check_digest_write_type(&from, &target_spec, fragment)?;
	}
	let mut session = eval_context_from_query(context);
	session.target = Some(target.clone());
	cast_value_for_write(&session, value, &from, target_type, fragment)
}

pub(crate) fn write_target(expression: &Expression, source: Option<&ResolvedObject>) -> Option<TargetColumn> {
	let (Expression::Alias(alias), Some(source)) = (expression, source) else {
		return None;
	};
	let name = alias.alias.name();
	source.columns().iter().find(|column| column.name == name).map(|column| {
		TargetColumn::Resolved(ResolvedColumn::new(
			Fragment::internal(&column.name),
			source.clone(),
			column.clone(),
		))
	})
}

pub(crate) fn resolve_enums(
	expressions: &mut [Expression],
	source: Option<&ResolvedObject>,
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<(), ValueError> {
	if let Some(source) = source {
		for expression in expressions {
			resolve_enum_equality(expression, source, &context.services.catalog, rx, &mut |e| {
				enum_operand(context, e)
			})?;
		}
	}
	Ok(())
}

pub(crate) fn unbound_column(expression: &Expression) -> (String, FieldType) {
	(display_label(expression).text().to_string(), FieldType::from(ValueType::Any))
}

pub(crate) fn bind_named(
	expression: &Expression,
	layout: &RowLayout,
	ctx: &EvalContext,
) -> Result<(RowExpr, (String, FieldType)), ValueError> {
	let expr = RowExpr::bind(expression, layout, ctx)?;
	let column = (expr.name().to_string(), expr.field_type()?);
	Ok((expr, column))
}

pub(crate) fn no_input_source(
	expressions: &[Expression],
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<(Vec<Expression>, RowLayout, Row), ValueError> {
	match evaluate_udfs_no_input(expressions, context, rx)? {
		Some(source) => Ok(source),
		None => Ok((expressions.to_vec(), RowLayout::empty(), overlay_row([]))),
	}
}

pub(crate) struct MapNode {
	input: Box<dyn QueryNode>,
	projections: Vec<Projection>,
	system: Vec<RowSlot>,
	unbound: Option<ValueError>,
	context: Arc<QueryContext>,
	layout: RowLayout,
}

impl MapNode {
	#[instrument(name = "volcano::map::compile", level = "trace", skip_all)]
	pub fn new(
		input: Box<dyn QueryNode>,
		mut expressions: Vec<Expression>,
		forward: &[SystemColumn],
		source: Option<ResolvedObject>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		resolve_enums(&mut expressions, source.as_ref(), &context, rx)?;
		let (input, expressions, _) = UdfEvalNode::wrap_if_needed(input, &expressions, &context, rx)?;
		let input_layout = input.layout();
		let mut projections = Vec::with_capacity(expressions.len());
		let mut columns = Vec::with_capacity(expressions.len());
		let mut unbound = None;
		for expression in expressions {
			if unbound.is_some() {
				columns.push(unbound_column(&expression));
				continue;
			}
			let target = write_target(&expression, context.source.as_ref());
			match Projection::bind(&expression, input_layout, target, &context) {
				Ok(projection) => {
					columns.push((projection.name().to_string(), projection.field_type().clone()));
					projections.push(projection);
				}
				Err(error) => {
					columns.push(unbound_column(&expression));
					unbound = Some(error);
				}
			}
		}
		let mut system = Vec::new();
		for column in input_layout.columns().iter().filter(|column| forwarded(&column.name, forward)) {
			columns.push((column.name.clone(), column.field_type.clone()));
			system.push(column.slot);
		}
		Ok(Self {
			layout: RowLayout::overlay(columns)?,
			input,
			projections,
			system,
			unbound,
			context,
		})
	}
}

impl QueryNode for MapNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::map::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = self.input.next(rx, ctx)? else {
			return Ok(None);
		};
		let mut values = Vec::with_capacity(self.projections.len() + self.system.len());
		for projection in &self.projections {
			values.push(projection.eval(&row, &self.context, false)?);
		}
		values.extend(self.system.iter().map(|slot| row.value(*slot)));
		Ok(Some(overlay_row(values)))
	}
}

pub(crate) struct MapWithoutInputNode {
	exprs: Vec<RowExpr>,
	source: Row,
	unbound: Option<ValueError>,
	done: bool,
	context: Arc<QueryContext>,
	layout: RowLayout,
}

impl MapWithoutInputNode {
	#[instrument(name = "volcano::map::noinput::compile", level = "trace", skip_all)]
	pub fn new(
		expressions: Vec<Expression>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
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

impl QueryNode for MapWithoutInputNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::map::noinput::next", level = "trace", skip_all)]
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
