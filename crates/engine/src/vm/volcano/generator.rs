// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc, vec::IntoIter};

use arrow_array::{ArrayRef, new_empty_array};
use arrow_schema::{FieldRef, Schema};
use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_core::{
	expression::{Expression, name::display_label, reference::CallExpression},
	internal_error,
	value::column::{factory::any, nulls::split_nulls},
};
use reifydb_evaluate::{
	expression::eval::evaluate,
	tree::{Layout, ResolvedExpr},
};
use reifydb_routine_abi::{Function, Procedure, context::FunctionContext};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		column_view::ColumnView,
		value_type::{
			ValueType,
			field::{FieldType, from_field},
		},
	},
};
use tracing::instrument;

use crate::{
	error::EngineError,
	vm::{
		callable::{CallSite, ProcedureCall, invoke_procedure_routine},
		volcano::{
			border::split_batch,
			compile::Typing,
			layout::{LayoutColumn, RowLayout, overlay_row},
			query::{QueryContext, QueryNode, eval_context_from_query},
		},
	},
};

pub(crate) struct GeneratorNode {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

impl GeneratorNode {
	#[instrument(level = "trace", skip_all, name = "volcano::generator::compile")]
	pub fn new(
		function_name: Fragment,
		expressions: Vec<Expression>,
		context: &QueryContext,
		txn: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let name = function_name.text();
		if let Some(function) = context.services.routines.get_generator_function(name) {
			function.arity().check(&function_name, expressions.len())?;
			let columns = eval_params(&expressions, context)?;
			return generate_function(function, &function_name, columns, context);
		}
		if let Some(procedure) = context.services.routines.get_procedure(name) {
			let columns = eval_params(&expressions, context)?;
			return invoke_procedure(procedure, &function_name, columns, context, txn);
		}
		Err(EngineError::GeneratorNotFound {
			name: name.to_string(),
			fragment: function_name.clone(),
		}
		.into())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::generator::compile_call")]
	pub fn from_call(expression: &Expression, context: &QueryContext) -> Result<Self, ValueError> {
		let (call, alias) = row_changing_call(expression)
			.ok_or_else(|| internal_error!("a generator source needs a whole-expression call"))?;
		let function =
			context.services.routines.get_scalar_function(call.func.0.text()).ok_or_else(|| {
				internal_error!("row-changing routine {} vanished", call.func.0.text())
			})?;
		function.arity().check(&call.func.0, call.args.len())?;
		let session = eval_context_from_query(context);
		let eval_ctx = session.with_eval_empty();
		let indexes = function.type_argument_indexes();
		let mut columns = Vec::with_capacity(call.args.len());
		for (index, argument) in call.args.iter().enumerate() {
			columns.push(match argument {
				Expression::Column(column) if indexes.contains(&index) => {
					match ValueType::from_str(column.0.name.text()) {
						Ok(ty) => any(column.0.name.text(), [Value::Type(ty)]),
						Err(_) => evaluate(&eval_ctx, argument)?,
					}
				}
				_ => evaluate(&eval_ctx, argument)?,
			});
		}
		let types = columns
			.iter()
			.map(|column| {
				Ok((
					ColumnView::try_from(&split_nulls(column.clone())?.0)?.get_type(),
					column.0.is_nullable(),
				))
			})
			.collect::<Result<Vec<(ValueType, bool)>, ValueError>>()?;
		let input_types: Vec<ValueType> = types
			.iter()
			.map(|(value_type, optional)| match optional {
				true => ValueType::Option(Box::new(value_type.inner_type().clone())),
				false => value_type.clone(),
			})
			.collect();
		let output = function.generate_output(&call.func.0, &types);
		let Some((_, first_type)) = output.first() else {
			return Err(internal_error!("{} declared no output column", display_label(expression).text()));
		};
		let rows = match first_values(&columns)? {
			None => Vec::new(),
			Some(values)
				if function.propagates_options()
					&& values.iter().any(|value| matches!(value, Value::None { .. })) =>
			{
				vec![overlay_row(
					output.iter()
						.map(|(_, value_type)| Value::none_of(value_type.inner_type().clone())),
				)]
			}
			Some(values) => {
				let mut function_ctx = FunctionContext {
					fragment: call.func.0.clone(),
					identity: context.identity,
					runtime_context: &context.services.runtime_context,
					statement: &context.statement,
					input_types: &input_types,
				};
				function.generate(&mut function_ctx, &values)
					.map_err(|error| error.with_context(call.func.0.clone(), false))?
			}
		};
		let name = alias.unwrap_or_else(|| display_label(&Expression::Call(call.clone())).text().to_string());
		Ok(Self {
			layout: RowLayout::new(vec![LayoutColumn {
				name,
				field_type: FieldType::from(first_type.clone()),
				slot: RowSlot::Overlay(0),
			}]),
			rows: rows.into_iter(),
		})
	}
}

impl GeneratorNode {
	pub(crate) fn layout_only(layout: RowLayout) -> Self {
		Self {
			layout,
			rows: Vec::new().into_iter(),
		}
	}

	pub(crate) fn typed(
		function_name: Fragment,
		expressions: Vec<Expression>,
		context: &QueryContext,
		typing: &Typing<'_>,
	) -> Result<Self, ValueError> {
		let name = function_name.text();
		if let Some(function) = context.services.routines.get_generator_function(name) {
			function.arity().check(&function_name, expressions.len())?;
			let session = eval_context_from_query(context);
			let eval_ctx = session.with_eval_empty();
			let empty = Layout::of(Arc::new(Schema::empty()));
			let types = expressions
				.iter()
				.map(|expression| {
					let field = ResolvedExpr::new(expression.clone(), "generator")
						.bind_field(&empty, &eval_ctx)?;
					let column = (field.clone(), new_empty_array(field.data_type()));
					Ok((
						ColumnView::try_from(&split_nulls(column)?.0)?.get_type(),
						field.is_nullable(),
					))
				})
				.collect::<Result<Vec<_>, ValueError>>()?;
			let output = function.generate_output(&function_name, &types);
			return Ok(Self::layout_only(RowLayout::overlay(
				output.into_iter().map(|(name, value_type)| (name, FieldType::from(value_type))),
			)?));
		}
		if let Some(procedure) = context.services.routines.get_procedure(name) {
			return match procedure.output() {
				Some(output) => Ok(Self::layout_only(RowLayout::overlay(
					output.into_iter()
						.map(|(name, value_type)| (name, FieldType::from(value_type))),
				)?)),
				None => Err(typing.refuse(&format!("the procedure {name}, which declares no output"))),
			};
		}
		Err(EngineError::GeneratorNotFound {
			name: name.to_string(),
			fragment: function_name.clone(),
		}
		.into())
	}

	pub(crate) fn typed_call(expression: &Expression, context: &QueryContext) -> Result<Self, ValueError> {
		let session = eval_context_from_query(context);
		let eval_ctx = session.with_eval_empty();
		let field = ResolvedExpr::new(expression.clone(), "generator")
			.bind_field(&Layout::of(Arc::new(Schema::empty())), &eval_ctx)?;
		Ok(Self::layout_only(RowLayout::overlay([(field.name().clone(), from_field(&field)?)])?))
	}
}

pub(crate) fn is_row_changing_call(expression: &Expression, context: &QueryContext) -> bool {
	row_changing_call(expression).is_some_and(|(call, _)| {
		context.services
			.routines
			.get_scalar_function(call.func.0.text())
			.is_some_and(|function| function.changes_row_count())
	})
}

fn row_changing_call(expression: &Expression) -> Option<(&CallExpression, Option<String>)> {
	match expression {
		Expression::Call(call) => Some((call, None)),
		Expression::Alias(alias) => match alias.expression.as_ref() {
			Expression::Call(call) => Some((call, Some(alias.alias.name().to_string()))),
			_ => None,
		},
		_ => None,
	}
}

fn first_values(columns: &[(FieldRef, ArrayRef)]) -> Result<Option<Vec<Value>>, ValueError> {
	let mut values = Vec::with_capacity(columns.len());
	for column in columns {
		let view = ColumnView::try_from(column)?;
		if view.len() == 0 {
			return Ok(None);
		}
		values.push(view.get_value(0));
	}
	Ok(Some(values))
}

#[instrument(level = "trace", skip_all, name = "volcano::generator::eval_params")]
fn eval_params(expressions: &[Expression], context: &QueryContext) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
	let session = eval_context_from_query(context);
	let evaluation_ctx = session.with_eval_empty();
	expressions.iter().map(|expression| evaluate(&evaluation_ctx, expression)).collect()
}

fn param_values(columns: &[(FieldRef, ArrayRef)]) -> Result<Vec<Value>, ValueError> {
	columns.iter().map(|column| Ok(ColumnView::try_from(column)?.get_value(0))).collect()
}

#[instrument(level = "trace", skip_all, name = "volcano::generator::invoke")]
fn generate_function(
	function: Arc<dyn Function>,
	function_name: &Fragment,
	columns: Vec<(FieldRef, ArrayRef)>,
	context: &QueryContext,
) -> Result<GeneratorNode, ValueError> {
	let values = param_values(&columns)?;
	let input_types: Vec<ValueType> = columns
		.iter()
		.map(|column| Ok(ColumnView::try_from(column)?.get_type()))
		.collect::<Result<_, ValueError>>()?;
	let mut function_ctx = FunctionContext {
		fragment: function_name.clone(),
		identity: context.identity,
		runtime_context: &context.services.runtime_context,
		statement: &context.statement,
		input_types: &input_types,
	};
	let rows = function.generate(&mut function_ctx, &values)?;
	let argument_types: Vec<(ValueType, bool)> = input_types
		.iter()
		.map(|value_type| (value_type.inner_type().clone(), value_type.is_option()))
		.collect();
	let output = function.generate_output(function_name, &argument_types);
	let layout =
		RowLayout::overlay(output.into_iter().map(|(name, value_type)| (name, FieldType::from(value_type))))?;
	Ok(GeneratorNode {
		layout,
		rows: rows.into_iter(),
	})
}

#[instrument(level = "trace", skip_all, name = "volcano::generator::procedure")]
fn invoke_procedure(
	procedure: Arc<dyn Procedure>,
	function_name: &Fragment,
	columns: Vec<(FieldRef, ArrayRef)>,
	context: &QueryContext,
	txn: &mut Transaction<'_>,
) -> Result<GeneratorNode, ValueError> {
	let params = Params::Ordinal(Arc::new(param_values(&columns)?));
	let batch = invoke_procedure_routine(
		&context.services,
		&context.symbols,
		txn,
		context.identity,
		ProcedureCall {
			routine: &procedure,
			fragment: function_name,
			target: function_name.text(),
			params: &params,
		},
		CallSite::Named,
	)?;
	let (layout, rows) = split_batch(&batch)?;
	Ok(GeneratorNode {
		layout,
		rows: rows.into_iter(),
	})
}

impl QueryNode for GeneratorNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::generator::next")]
	fn next<'a>(&mut self, _txn: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Ok(self.rows.next())
	}
}
