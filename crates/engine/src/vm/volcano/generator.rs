// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, vec::IntoIter};

use arrow_array::new_empty_array;
use arrow_schema::Schema;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{expression::Expression, value::column::nulls::split_nulls};
use reifydb_evaluate::tree::{Layout, Tree, row::eval_constant};
use reifydb_routine_abi::{Generator, Procedure, context::GeneratorContext, value_call::split_batch};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		column_view::ColumnView,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use crate::{
	error::EngineError,
	vm::{
		callable::{CallSite, ProcedureCall, invoke_procedure_routine},
		volcano::{
			compile::Typing,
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
		if let Some(generator) = context.services.routines.get_generator(name) {
			generator.arity().check(&function_name, expressions.len())?;
			let params = eval_params(&expressions, context)?;
			return run_generator(generator, &function_name, params, context);
		}
		if let Some(procedure) = context.services.routines.get_procedure(name) {
			let params = eval_params(&expressions, context)?;
			return invoke_procedure(procedure, &function_name, params, context, txn);
		}
		Err(EngineError::GeneratorNotFound {
			name: name.to_string(),
			fragment: function_name.clone(),
		}
		.into())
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
		if let Some(generator) = context.services.routines.get_generator(name) {
			generator.arity().check(&function_name, expressions.len())?;
			let session = eval_context_from_query(context);
			let eval_ctx = session.with_eval_empty();
			let empty = Layout::of(Arc::new(Schema::empty()));
			let types = expressions
				.iter()
				.map(|expression| {
					let field = Tree::resolve(expression, &empty, &eval_ctx)?.field().clone();
					let column = (field.clone(), new_empty_array(field.data_type()));
					Ok((
						ColumnView::try_from(&split_nulls(column)?.0)?.get_type(),
						field.is_nullable(),
					))
				})
				.collect::<Result<Vec<_>, ValueError>>()?;
			let output = generator.output(&function_name, &types);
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
}

#[instrument(level = "trace", skip_all, name = "volcano::generator::eval_params")]
fn eval_params(expressions: &[Expression], context: &QueryContext) -> Result<Vec<(ValueType, Value)>, ValueError> {
	let session = eval_context_from_query(context);
	let evaluation_ctx = session.with_eval_empty();
	expressions
		.iter()
		.map(|expression| {
			let (field_type, value) = eval_constant(expression, &evaluation_ctx)?;
			Ok((field_type.value_type.unwrap_or(ValueType::Any), value))
		})
		.collect()
}

#[instrument(level = "trace", skip_all, name = "volcano::generator::invoke")]
fn run_generator(
	generator: Arc<dyn Generator>,
	function_name: &Fragment,
	params: Vec<(ValueType, Value)>,
	context: &QueryContext,
) -> Result<GeneratorNode, ValueError> {
	let (input_types, values): (Vec<ValueType>, Vec<Value>) = params.into_iter().unzip();
	let mut generator_ctx = GeneratorContext {
		fragment: function_name.clone(),
		identity: context.identity,
		runtime_context: &context.services.runtime_context,
		statement: &context.statement,
		input_types: &input_types,
	};
	let rows = generator.execute(&mut generator_ctx, &values)?;
	let argument_types: Vec<(ValueType, bool)> = input_types
		.iter()
		.map(|value_type| (value_type.inner_type().clone(), value_type.is_option()))
		.collect();
	let output = generator.output(function_name, &argument_types);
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
	params: Vec<(ValueType, Value)>,
	context: &QueryContext,
	txn: &mut Transaction<'_>,
) -> Result<GeneratorNode, ValueError> {
	let params = Params::Ordinal(Arc::new(params.into_iter().map(|(_, value)| value).collect()));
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
