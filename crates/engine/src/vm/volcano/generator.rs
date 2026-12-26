// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, vec::IntoIter};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_routine_abi::{Generator, Procedure, context::GeneratorContext};
use reifydb_rql_evaluate::tree::{Layout, Tree, row::eval_constant};
use reifydb_rql_expression::Expression;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		value_type::{field::FieldType, type_spec::TypeSpec},
	},
};
use tracing::instrument;

use crate::{
	error::EngineError,
	vm::{
		callable::{CallSite, ProcedureCall, invoke_procedure_routine},
		volcano::{
			compile::Typing,
			query::{Next, QueryContext, QueryNode, eval_context_from_query},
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
			return call_generator(generator, &function_name, &expressions, context);
		}
		let Some(procedure) = context.services.routines.get_procedure(name) else {
			return refuse_unknown(&function_name);
		};
		let params = eval_params(&expressions, context)?;
		invoke_procedure(procedure, &function_name, params, context, txn)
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
			return type_generator(generator, &function_name, &expressions, context);
		}
		let Some(procedure) = context.services.routines.get_procedure(name) else {
			return refuse_unknown(&function_name);
		};
		match procedure.output() {
			Some(output) => type_output(output),
			None => refuse_untyped(name, typing),
		}
	}
}

fn call_generator(
	generator: Arc<dyn Generator>,
	function_name: &Fragment,
	expressions: &[Expression],
	context: &QueryContext,
) -> Result<GeneratorNode, ValueError> {
	let arity = generator.arity();
	let count = expressions.len();
	arity.check(function_name, count)?;
	let params = eval_params(expressions, context)?;
	run_generator(generator, function_name, params, context)
}

fn type_generator(
	generator: Arc<dyn Generator>,
	function_name: &Fragment,
	expressions: &[Expression],
	context: &QueryContext,
) -> Result<GeneratorNode, ValueError> {
	let arity = generator.arity();
	let count = expressions.len();
	arity.check(function_name, count)?;
	let types = resolve_types(expressions, context)?;
	let output = generator.output(function_name, &types);
	type_output(output)
}

fn resolve_types(expressions: &[Expression], context: &QueryContext) -> Result<Vec<TypeSpec>, ValueError> {
	let session = eval_context_from_query(context);
	let eval_context = session.with_eval_empty();
	let empty = RowLayout::empty();
	let empty = Layout::of(&empty);
	expressions
		.iter()
		.map(|expression| {
			let field_type = Tree::resolve(expression, &empty, &eval_context)?.field_type()?;
			Ok(TypeSpec {
				value_type: field_type.value_type,
				optional: field_type.optional,
			})
		})
		.collect()
}

fn type_output(output: Vec<(String, TypeSpec)>) -> Result<GeneratorNode, ValueError> {
	let layout = output_layout(output)?;
	let node = GeneratorNode::layout_only(layout);
	Ok(node)
}

fn output_layout(output: Vec<(String, TypeSpec)>) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(output.into_iter().map(|(name, spec)| {
		(
			name,
			FieldType {
				optional: spec.optional,
				..FieldType::from(spec.value_type)
			},
		)
	}))
}

fn refuse_untyped(name: &str, typing: &Typing<'_>) -> Result<GeneratorNode, ValueError> {
	Err(typing.refuse(&format!("the procedure {name}, which declares no output")))
}

fn refuse_unknown(function_name: &Fragment) -> Result<GeneratorNode, ValueError> {
	Err(EngineError::GeneratorNotFound {
		name: function_name.text().to_string(),
		fragment: function_name.clone(),
	}
	.into())
}

#[instrument(level = "trace", skip_all, name = "volcano::generator::eval_params")]
fn eval_params(expressions: &[Expression], context: &QueryContext) -> Result<Vec<(TypeSpec, Value)>, ValueError> {
	let session = eval_context_from_query(context);
	let evaluation_ctx = session.with_eval_empty();
	let mut growing = context.symbols.memory().growing();
	expressions
		.iter()
		.map(|expression| {
			let (field_type, value) = eval_constant(expression, &evaluation_ctx)?;
			growing.add(&value)?;
			Ok((
				TypeSpec {
					value_type: field_type.value_type,
					optional: field_type.optional,
				},
				value,
			))
		})
		.collect()
}

#[instrument(level = "trace", skip_all, name = "volcano::generator::invoke")]
fn run_generator(
	generator: Arc<dyn Generator>,
	function_name: &Fragment,
	params: Vec<(TypeSpec, Value)>,
	context: &QueryContext,
) -> Result<GeneratorNode, ValueError> {
	let (argument_types, values) = split_params(params);
	let rows = execute_generator(&generator, function_name, (&argument_types, &values), context)?;
	let output = generator.output(function_name, &argument_types);
	let layout = output_layout(output)?;
	let rows = rows.into_iter();
	let node = GeneratorNode {
		layout,
		rows,
	};
	Ok(node)
}

fn split_params(params: Vec<(TypeSpec, Value)>) -> (Vec<TypeSpec>, Vec<Value>) {
	params.into_iter().unzip()
}

fn execute_generator(
	generator: &Arc<dyn Generator>,
	function_name: &Fragment,
	arguments: (&[TypeSpec], &[Value]),
	context: &QueryContext,
) -> Result<Vec<Row>, ValueError> {
	let (argument_types, values) = arguments;
	let mut generator_context = GeneratorContext {
		fragment: function_name.clone(),
		identity: context.identity,
		runtime_context: &context.services.runtime_context,
		statement: &context.statement,
		input_types: argument_types,
	};
	Ok(generator.execute(&mut generator_context, values)?)
}

#[instrument(level = "trace", skip_all, name = "volcano::generator::procedure")]
fn invoke_procedure(
	procedure: Arc<dyn Procedure>,
	function_name: &Fragment,
	params: Vec<(TypeSpec, Value)>,
	context: &QueryContext,
	txn: &mut Transaction<'_>,
) -> Result<GeneratorNode, ValueError> {
	let params = Params::Ordinal(Arc::new(params.into_iter().map(|(_, value)| value).collect()));
	let (layout, rows) = invoke_procedure_routine(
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
	fn next<'a>(&mut self, _txn: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		Ok(self.rows.next().into())
	}

	fn describe(&self) -> (&'static str, String) {
		("GeneratorNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
