// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, vec::IntoIter};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::expression::Expression;
use reifydb_evaluate::tree::{Layout, Tree, row::eval_constant};
use reifydb_routine_abi::{Generator, Procedure, context::GeneratorContext};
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
			let empty = Layout::of(&RowLayout::empty());
			let types = expressions
				.iter()
				.map(|expression| {
					let field_type = Tree::resolve(expression, &empty, &eval_ctx)?.field_type()?;
					Ok(TypeSpec {
						value_type: field_type.value_type,
						optional: field_type.optional,
					})
				})
				.collect::<Result<Vec<_>, ValueError>>()?;
			let output = generator.output(&function_name, &types);
			return Ok(Self::layout_only(RowLayout::overlay(output.into_iter().map(|(name, spec)| {
				(
					name,
					FieldType {
						optional: spec.optional,
						..FieldType::from(spec.value_type)
					},
				)
			}))?));
		}
		if let Some(procedure) = context.services.routines.get_procedure(name) {
			return match procedure.output() {
				Some(output) => Ok(Self::layout_only(RowLayout::overlay(output.into_iter().map(
					|(name, spec)| {
						(
							name,
							FieldType {
								optional: spec.optional,
								..FieldType::from(spec.value_type)
							},
						)
					},
				))?)),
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
fn eval_params(expressions: &[Expression], context: &QueryContext) -> Result<Vec<(TypeSpec, Value)>, ValueError> {
	let session = eval_context_from_query(context);
	let evaluation_ctx = session.with_eval_empty();
	expressions
		.iter()
		.map(|expression| {
			let (field_type, value) = eval_constant(expression, &evaluation_ctx)?;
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
	let (argument_types, values): (Vec<TypeSpec>, Vec<Value>) = params.into_iter().unzip();
	let mut generator_ctx = GeneratorContext {
		fragment: function_name.clone(),
		identity: context.identity,
		runtime_context: &context.services.runtime_context,
		statement: &context.statement,
		input_types: &argument_types,
	};
	let rows = generator.execute(&mut generator_ctx, &values)?;
	let output = generator.output(function_name, &argument_types);
	let layout = RowLayout::overlay(output.into_iter().map(|(name, spec)| {
		(
			name,
			FieldType {
				optional: spec.optional,
				..FieldType::from(spec.value_type)
			},
		)
	}))?;
	Ok(GeneratorNode {
		layout,
		rows: rows.into_iter(),
	})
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
	fn next<'a>(&mut self, _txn: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Ok(self.rows.next())
	}
}
