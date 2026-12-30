// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_model::{
	interface::{
		evaluate::TargetColumn,
		resolved::{
			column::ResolvedColumn,
			object::{ObjectColumns, ResolvedObject},
		},
	},
	value::write::check_digest_write_type,
};
use reifydb_rql_compiler::expression::variant::resolve_enum_equality;
use reifydb_rql_evaluate::{
	expression::{context::EvalContext, eval::cast_value_for_write},
	tree::row::{RowExpr, overlay_row},
};
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use crate::vm::volcano::{
	compile::Mode,
	inline::enum_param::enum_operand,
	layout::forwarded,
	query::{Next, QueryContext, QueryNode, eval_context_from_query, pull},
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
		let expr = bind_for_write(expression, layout, &target, context)?;
		let bound = expr.field_type()?;
		let target = keep_needed_cast(target, &bound);
		let field_type = written_type(bound, &target);
		let build_fragment = expression.lazy_fragment();
		let fragment = build_fragment.fragment();
		let projection = Self {
			fragment,
			expr,
			target,
			field_type,
		};
		Ok(projection)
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

fn bind_for_write(
	expression: &Expression,
	layout: &RowLayout,
	target: &Option<TargetColumn>,
	context: &QueryContext,
) -> Result<RowExpr, ValueError> {
	let mut session = eval_context_from_query(context);
	session.target = target.clone();
	RowExpr::bind(expression, layout, &session)
}

fn keep_needed_cast(target: Option<TargetColumn>, bound: &FieldType) -> Option<TargetColumn> {
	target.filter(|target| {
		let column_type = target.column_type();
		bound.value_type != column_type.value_type || bound.optional != column_type.optional
	})
}

fn written_type(bound: FieldType, target: &Option<TargetColumn>) -> FieldType {
	let Some(target) = target else {
		return bound;
	};
	let column_type = target.column_type();
	FieldType {
		optional: bound.optional || column_type.optional,
		..FieldType::from(column_type.value_type)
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

fn write_target(expression: &Expression, source: Option<&ObjectColumns<'_>>) -> Option<TargetColumn> {
	let (Expression::Alias(alias), Some(source)) = (expression, source) else {
		return None;
	};
	let name = alias.alias.name();
	source.find(name).map(|column| {
		TargetColumn::Resolved(ResolvedColumn::new(
			Fragment::internal(&column.name),
			source.object().clone(),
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
		let columns = source.lookup();
		for expression in expressions {
			resolve_enum_equality(expression, &columns, &context.services.catalog, rx, &mut |e| {
				enum_operand(context, e)
			})?;
		}
	}
	Ok(())
}

pub(crate) fn unbound_column(expression: &Expression) -> (String, FieldType) {
	(display_label(expression).text().to_string(), FieldType::from(ValueType::Any))
}

fn bind_named(
	expression: &Expression,
	layout: &RowLayout,
	ctx: &EvalContext,
) -> Result<(RowExpr, (String, FieldType)), ValueError> {
	let expr = RowExpr::bind(expression, layout, ctx)?;
	let column = (expr.name().to_string(), expr.field_type()?);
	Ok((expr, column))
}

#[derive(Default)]
pub(crate) struct ProjectionBinder {
	pub(crate) projections: Vec<Projection>,
	pub(crate) unbound: Option<ValueError>,
}

impl ProjectionBinder {
	pub(crate) fn bind(
		&mut self,
		expression: &Expression,
		layout: &RowLayout,
		target: Option<&ObjectColumns<'_>>,
		context: &QueryContext,
	) -> (String, FieldType) {
		if self.unbound.is_some() {
			return unbound_column(expression);
		}
		match bind_projection(expression, layout, target, context) {
			Ok(projection) => self.keep(projection),
			Err(error) => self.refuse(expression, error),
		}
	}

	fn keep(&mut self, projection: Projection) -> (String, FieldType) {
		let column = (projection.name().to_string(), projection.field_type().clone());
		self.projections.push(projection);
		column
	}

	fn refuse(&mut self, expression: &Expression, error: ValueError) -> (String, FieldType) {
		self.unbound.replace(error);
		unbound_column(expression)
	}
}

fn bind_projection(
	expression: &Expression,
	layout: &RowLayout,
	target: Option<&ObjectColumns<'_>>,
	context: &QueryContext,
) -> Result<Projection, ValueError> {
	let target = write_target(expression, target);
	Projection::bind(expression, layout, target, context)
}

#[derive(Default)]
pub(crate) struct ExpressionBinder {
	pub(crate) exprs: Vec<RowExpr>,
	pub(crate) columns: Vec<(String, FieldType)>,
	pub(crate) unbound: Option<ValueError>,
}

impl ExpressionBinder {
	pub(crate) fn bind_all(&mut self, expressions: &[Expression], layout: &RowLayout, context: &QueryContext) {
		let session = eval_context_from_query(context);
		let eval_context = session.with_eval_empty();
		for expression in expressions {
			self.bind(expression, layout, &eval_context);
		}
	}

	fn bind(&mut self, expression: &Expression, layout: &RowLayout, context: &EvalContext) {
		if self.unbound.is_some() {
			return self.add_unbound(expression);
		}
		match bind_named(expression, layout, context) {
			Ok((expr, column)) => self.keep(expr, column),
			Err(error) => self.refuse(expression, error),
		}
	}

	fn add_unbound(&mut self, expression: &Expression) {
		let column = unbound_column(expression);
		self.columns.push(column);
	}

	fn keep(&mut self, expr: RowExpr, column: (String, FieldType)) {
		self.columns.push(column);
		self.exprs.push(expr);
	}

	fn refuse(&mut self, expression: &Expression, error: ValueError) {
		self.add_unbound(expression);
		self.unbound.replace(error);
	}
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
		mode: Mode<'_>,
	) -> Result<Self, ValueError> {
		let source = source.as_ref();
		resolve_enums(&mut expressions, source, &context, rx)?;
		let (input, expressions, _) = UdfEvalNode::wrap_if_needed(input, &expressions, &context, rx, mode)?;
		let input_layout = input.layout();
		let (binder, mut columns) = bind_projections(&expressions, input_layout, &context);
		let system = forward_system_columns(&mut columns, input_layout, forward);
		let layout = RowLayout::overlay(columns)?;
		let node = Self {
			input,
			projections: binder.projections,
			system,
			unbound: binder.unbound,
			context,
			layout,
		};
		Ok(node)
	}
}

fn bind_projections(
	expressions: &[Expression],
	layout: &RowLayout,
	context: &QueryContext,
) -> (ProjectionBinder, Vec<(String, FieldType)>) {
	let target = context.source.as_ref().map(ResolvedObject::lookup);
	let mut binder = ProjectionBinder::default();
	let columns = expressions
		.iter()
		.map(|expression| binder.bind(expression, layout, target.as_ref(), context))
		.collect();
	(binder, columns)
}

fn forward_system_columns(
	columns: &mut Vec<(String, FieldType)>,
	layout: &RowLayout,
	forward: &[SystemColumn],
) -> Vec<RowSlot> {
	let mut system = Vec::new();
	for column in layout.columns().iter().filter(|column| forwarded(&column.name, forward)) {
		columns.push((column.name.clone(), column.field_type.clone()));
		system.push(column.slot);
	}
	system
}

impl QueryNode for MapNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::map::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = pull!(self.input.next(rx, ctx)) else {
			return Ok(Next::Done);
		};
		let capacity = self.projections.len() + self.system.len();
		let evaluated = self.projections.iter().map(|projection| projection.eval(&row, &self.context, false));
		let mut values = self.context.symbols.memory().collect(capacity, evaluated)?;
		values.extend(self.system.iter().map(|slot| row.value(*slot)));
		Ok(Next::Row(overlay_row(values)))
	}

	fn describe(&self) -> (&'static str, String) {
		("MapNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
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
		let mut binder = ExpressionBinder::default();
		binder.bind_all(&expressions, &source_layout, &context);
		let layout = RowLayout::overlay(binder.columns)?;
		let node = Self {
			exprs: binder.exprs,
			source,
			unbound: binder.unbound,
			done: false,
			context,
			layout,
		};
		Ok(node)
	}
}

impl QueryNode for MapWithoutInputNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::map::noinput::next", level = "trace", skip_all)]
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
		("MapWithoutInputNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
