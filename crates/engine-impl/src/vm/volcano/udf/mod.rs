// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_engine_api::error::EngineError;
use reifydb_model::internal_error;
use reifydb_rql_evaluate::{
	error::STILL_RUNNING,
	expression::{
		context::EvalContext,
		udf_extract::{ExtractedStep, ExtractedUdf, extract_udf_calls},
	},
	stack::{SymbolTable, callee::Callee},
	tree::row::overlay_row,
};
use reifydb_rql_expression::{AliasExpression, Expression, reference::IdentExpression};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, value_type::field::FieldType},
};
use tracing::instrument;

use crate::vm::{
	exec::call::return_column::{cast_value_to_parameter_type, check_arity, declared_return_value},
	vm::suspend::Outcome,
	volcano::{
		compile::{Mode, built},
		query::{Next, QueryContext, QueryNode, WaitId, eval_context_from_query, pull},
		udf::{
			bind::{
				BoundCondition, BoundStep, BoundSteps, BoundUdfCall, BoundWork, bind_steps,
				splice_expressions,
			},
			body::CompiledBody,
			guard::are_met,
			no_input::NoInputSteps,
			run::UdfRun,
		},
	},
};

mod bind;
mod body;
mod guard;
mod no_input;
mod query_typer;
mod run;

const QUERY_DEPTH_MAX: usize = 64;
const CALL_DEPTH_EXCEEDED: &str = "CALLABLE_005";

pub(crate) struct UdfEvalNode {
	input: Box<dyn QueryNode>,
	steps: Vec<BoundStep>,
	unbound: Option<ValueError>,
	context: Arc<QueryContext>,
	layout: RowLayout,
	paused: Option<PausedCall>,
}

impl UdfEvalNode {
	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::compile")]
	fn new(
		input: Box<dyn QueryNode>,
		steps: Vec<ExtractedStep>,
		rewritten: &[Expression],
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<(Box<dyn QueryNode>, Vec<(String, Expression)>), ValueError> {
		check_arities(&steps)?;
		let input_layout = input.layout();
		let mut columns = list_columns(input_layout);
		let bound = bind_or_defer(steps, rewritten, &columns, &context, rx)?;
		columns.extend(bound.results);
		if bound.steps.is_empty() && bound.unbound.is_none() {
			return Ok((input, bound.spliced));
		}
		let layout = RowLayout::overlay(columns)?;
		let node = Self {
			input,
			steps: bound.steps,
			unbound: bound.unbound,
			layout,
			context,
			paused: None,
		};
		let node: Box<dyn QueryNode> = Box::new(node);
		Ok((node, bound.spliced))
	}

	pub fn wrap_if_needed(
		input: Box<dyn QueryNode>,
		expressions: &[Expression],
		context: &Arc<QueryContext>,
		rx: &mut Transaction<'_>,
		mode: Mode<'_>,
	) -> Result<(Box<dyn QueryNode>, Vec<Expression>, Vec<String>), ValueError> {
		let (rewritten, udf_calls) = extract_calls(expressions, context)?;
		if udf_calls.is_empty() {
			return keep_unwrapped(input, expressions);
		}
		let names = list_result_names(&udf_calls);
		let context = context.clone();
		let (node, spliced) = UdfEvalNode::new(input, udf_calls, &rewritten, context, rx)?;
		let rewritten = splice_expressions(&rewritten, &spliced);
		Ok((built(node, mode, false), rewritten, names))
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::call")]
	fn start_call(&self, call: &BoundUdfCall, current: &Row) -> Result<UdfRun, ValueError> {
		let values = self.eval_arguments(call, current)?;
		let session = eval_context_from_query(&self.context);
		let eval_context = session.with_eval_empty();
		let arguments = cast_arguments(&eval_context, &call.udf, values)?;
		UdfRun::new(&self.context, &call.udf, arguments, &call.parameter_types)
	}

	fn finish_call(&self, call: &BoundUdfCall, run: UdfRun) -> Result<Value, ValueError> {
		let result = run.finish();
		let session = eval_context_from_query(&self.context);
		let eval_context = session.with_eval_empty();
		declared_return_value(&eval_context, result, &call.return_type, &call.udf.name, &call.udf.fragment)
	}

	fn eval_arguments(&self, call: &BoundUdfCall, current: &Row) -> Result<Vec<(Value, FieldType)>, ValueError> {
		let mut values = Vec::with_capacity(call.args.len());
		let mut growing = self.context.symbols.memory().growing();
		for arg in &call.args {
			let value = arg.eval(current, &self.context.statement)?;
			growing.add(&value)?;
			values.push((value, arg.field_type()?));
		}
		Ok(values)
	}

	fn eval_body(&self, call: &BoundUdfCall, body: &CompiledBody, current: &Row) -> Result<Value, ValueError> {
		let arguments = self.eval_arguments(call, current)?;
		body.eval(arguments.into_iter().map(|(value, _)| value).collect(), &self.context)
	}

	fn eval_condition(&self, condition: &BoundCondition, current: &Row) -> Result<Value, ValueError> {
		condition.value.eval(current, &self.context.statement)
	}

	fn append_steps(
		&mut self,
		rx: &mut Transaction<'_>,
		mut values: Vec<Value>,
		first: usize,
	) -> Result<Next, ValueError> {
		let context = Arc::clone(&self.context);
		let mut growing = context.symbols.memory().growing();
		values.iter().try_for_each(|value| growing.add(value))?;
		for index in first..self.steps.len() {
			let step = &self.steps[index];
			if !are_met(&step.guards, &values) {
				values.push(Value::none());
				continue;
			}
			let current = copy_row(&values);
			let call = match &step.work {
				BoundWork::Call(call) => call,
				BoundWork::Condition(condition) => {
					let value = self.eval_condition(condition, &current)?;
					growing.add(&value)?;
					values.push(value);
					continue;
				}
			};
			if let Some(body) = &call.body {
				let value = self.eval_body(call, body, &current)?;
				growing.add(&value)?;
				values.push(value);
				continue;
			}
			let mut run = self.start_call(call, &current)?;
			match run.start(rx, &self.context, &call.udf)? {
				Outcome::Paused(wait) => return Ok(self.pause(values, index, run, wait)),
				Outcome::Done => {
					let value = self.finish_call(call, run)?;
					growing.add(&value)?;
					values.push(value);
				}
			}
		}
		Ok(Next::Row(overlay_row(values)))
	}

	fn resume_call(&mut self, rx: &mut Transaction<'_>, paused: PausedCall) -> Result<Next, ValueError> {
		let PausedCall {
			mut values,
			index,
			mut run,
		} = paused;
		if let Outcome::Paused(wait) = run.resume(rx, &self.context)? {
			return Ok(self.pause(values, index, run, wait));
		}
		let BoundWork::Call(call) = &self.steps[index].work else {
			return Err(internal_error!("the paused step {} is not a call", index));
		};
		values.push(self.finish_call(call, run)?);
		self.append_steps(rx, values, index + 1)
	}

	fn pause(&mut self, values: Vec<Value>, index: usize, run: UdfRun, wait: WaitId) -> Next {
		self.paused = Some(PausedCall {
			values,
			index,
			run,
		});
		Next::Pending(wait)
	}
}

struct PausedCall {
	values: Vec<Value>,
	index: usize,
	run: UdfRun,
}

struct DeferredSteps {
	steps: Vec<BoundStep>,
	results: Vec<(String, FieldType)>,
	spliced: Vec<(String, Expression)>,
	unbound: Option<ValueError>,
}

fn check_arities(steps: &[ExtractedStep]) -> Result<(), ValueError> {
	for step in steps {
		if let ExtractedStep::Call(udf) = step {
			check_arity(&udf.callable.parameters, udf.arg_expressions.len(), &udf.name, &udf.fragment)?;
		}
	}
	Ok(())
}

fn list_columns(layout: &RowLayout) -> Vec<(String, FieldType)> {
	layout.columns().iter().map(|column| (column.name.clone(), column.field_type.clone())).collect()
}

fn list_result_names(steps: &[ExtractedStep]) -> Vec<String> {
	steps.iter().map(|step| step.result_column().text().to_string()).collect()
}

fn bind_or_defer(
	steps: Vec<ExtractedStep>,
	rewritten: &[Expression],
	columns: &[(String, FieldType)],
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<DeferredSteps, ValueError> {
	let names = list_result_names(&steps);
	let bound = bind_steps(steps, rewritten, columns, context, rx);
	match bound {
		Ok(bound) => keep_bound(bound),
		Err(error) => defer_failure(names, error),
	}
}

fn keep_bound(bound: BoundSteps) -> Result<DeferredSteps, ValueError> {
	let names = bound.steps.iter().map(|step| match &step.work {
		BoundWork::Condition(bound) => bound.condition.result_column.text().to_string(),
		BoundWork::Call(call) => call.udf.result_column.text().to_string(),
	});
	Ok(DeferredSteps {
		results: names.zip(bound.result_types).collect(),
		steps: bound.steps,
		spliced: bound.spliced,
		unbound: None,
	})
}

fn enter_query_call(symbols: &mut SymbolTable, callee: Callee, call: &Fragment) -> Result<(), ValueError> {
	if symbols.query_depth() >= QUERY_DEPTH_MAX {
		return Err(EngineError::CallDepthExceeded {
			max: QUERY_DEPTH_MAX,
		}
		.into());
	}
	symbols.enter_query_call(callee, call)
}

fn defer_failure(names: Vec<String>, error: ValueError) -> Result<DeferredSteps, ValueError> {
	if [STILL_RUNNING, CALL_DEPTH_EXCEEDED].contains(&error.0.code.as_str()) {
		return Err(error);
	}
	Ok(DeferredSteps {
		steps: Vec::new(),
		results: names.into_iter().map(|name| (name, FieldType::optional_any())).collect(),
		spliced: Vec::new(),
		unbound: Some(error),
	})
}

type WrappedInput = (Box<dyn QueryNode>, Vec<Expression>, Vec<String>);

fn keep_unwrapped(input: Box<dyn QueryNode>, expressions: &[Expression]) -> Result<WrappedInput, ValueError> {
	Ok((input, expressions.to_vec(), Vec::new()))
}

fn extract_calls(
	expressions: &[Expression],
	context: &QueryContext,
) -> Result<(Vec<Expression>, Vec<ExtractedStep>), ValueError> {
	let mut counter = 0;
	let mut udf_calls = Vec::new();
	let mut rewritten = Vec::with_capacity(expressions.len());
	for expression in expressions {
		let (extracted, udfs) = extract_udf_calls(expression, &context.symbols, &mut counter);
		let named = match expression {
			Expression::Alias(_) => extracted,
			_ if udfs.is_empty() => extracted,
			_ => {
				let label = display_label(expression);
				Expression::Alias(AliasExpression {
					alias: IdentExpression(label.clone()),
					expression: Box::new(extracted),
					fragment: label,
				})
			}
		};
		rewritten.push(named);
		udf_calls.extend(udfs);
	}
	context.symbols.memory().check()?;
	Ok((rewritten, udf_calls))
}

fn cast_arguments(
	context: &EvalContext,
	udf: &ExtractedUdf,
	values: Vec<(Value, FieldType)>,
) -> Result<Vec<Value>, ValueError> {
	let mut arguments = Vec::with_capacity(values.len());
	for ((value, argument_type), parameter) in values.into_iter().zip(udf.callable.parameters.iter()) {
		arguments.push(cast_value_to_parameter_type(context, parameter, value, &argument_type)?);
	}
	Ok(arguments)
}

fn list_values(layout: &RowLayout, row: &Row) -> Vec<Value> {
	layout.values(row).into_vec()
}

fn copy_row(values: &[Value]) -> Row {
	overlay_row(values.iter().cloned())
}

impl QueryNode for UdfEvalNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		if let Some(paused) = self.paused.take() {
			return self.resume_call(rx, paused);
		}
		let Some(row) = pull!(self.input.next(rx, ctx)) else {
			return Ok(Next::Done);
		};
		let values = list_values(self.input.layout(), &row);
		self.append_steps(rx, values, 0)
	}

	fn describe(&self) -> (&'static str, String) {
		("UdfEvalNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}

pub(crate) fn evaluate_udfs_no_input(
	expressions: &[Expression],
	ctx: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<Option<(Vec<Expression>, RowLayout, Row)>, ValueError> {
	let (rewritten, steps) = extract_calls(expressions, ctx)?;
	if steps.is_empty() {
		return Ok(None);
	}
	let mut evaluated = NoInputSteps::new(ctx, rx, steps.len());
	for step in steps {
		evaluated.evaluate(step)?;
	}
	evaluated.finish(&rewritten)
}
