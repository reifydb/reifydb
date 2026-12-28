// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_rql_evaluate::{
	expression::udf_extract::{ExtractedCondition, ExtractedStep, ExtractedUdf, Guard},
	memory::GrowingRow,
	tree::row::{RowExpr, overlay_row},
};
use reifydb_rql_expression::Expression;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::TypeConstraint,
		value_type::{field::FieldType, type_spec::TypeSpec},
	},
};

use crate::vm::{
	exec::call::return_column::{cast_value_to_parameter_type, check_arity, declared_return_value},
	volcano::{
		query::{QueryContext, eval_context_from_query},
		udf::{
			bind::{
				Signature, argument_spec, compile_body, constraint_field_type, parameter_type,
				return_type_of, splice, splice_expressions,
			},
			guard::{are_met, bind_guards},
			run::run_on_vm,
		},
		udf_inline::Inliner,
		udf_splice::splice_columns,
	},
};

pub(crate) struct NoInputSteps<'a, 'r, 'tx> {
	context: &'a QueryContext,
	rx: &'r mut Transaction<'tx>,
	columns: Vec<(String, FieldType)>,
	values: Vec<Value>,
	growing: GrowingRow<'a>,
	spliced: Vec<(String, Expression)>,
	results_before: Vec<usize>,
}

struct BoundArguments {
	args: Vec<RowExpr>,
	arg_types: Vec<TypeSpec>,
	parameter_types: Vec<FieldType>,
}

impl<'a, 'r, 'tx> NoInputSteps<'a, 'r, 'tx> {
	pub(crate) fn new(context: &'a QueryContext, rx: &'r mut Transaction<'tx>, count: usize) -> Self {
		Self {
			context,
			rx,
			columns: Vec::with_capacity(count),
			values: Vec::with_capacity(count),
			growing: context.symbols.memory().growing(),
			spliced: Vec::new(),
			results_before: Vec::with_capacity(count),
		}
	}

	pub(crate) fn evaluate(&mut self, step: ExtractedStep) -> Result<(), ValueError> {
		self.results_before.push(self.columns.len());
		match step {
			ExtractedStep::Condition(condition) => self.evaluate_condition(condition),
			ExtractedStep::Call(udf) => self.evaluate_call(udf),
		}
	}

	fn evaluate_condition(&mut self, condition: ExtractedCondition) -> Result<(), ValueError> {
		let first = self.results_before[self.results_before.len() - 1 - condition.nested_steps];
		let expression = splice_columns(&condition.expression, &self.spliced);
		let session = eval_context_from_query(self.context);
		let layout = RowLayout::overlay(self.columns[first..].iter().cloned())?;
		let bound = RowExpr::bind(&expression, &layout, &session.with_eval_empty())?;
		let value = match self.is_needed(&condition.guards)? {
			true => {
				bound.eval(&overlay_row(self.values[first..].iter().cloned()), &self.context.statement)?
			}
			false => Value::none(),
		};
		self.growing.add(&value)?;
		self.values.push(value);
		self.columns.push((condition.result_column.text().to_string(), bound.field_type()?));
		Ok(())
	}

	fn is_needed(&self, guards: &[Guard]) -> Result<bool, ValueError> {
		Ok(are_met(&bind_guards(guards, &self.columns)?, &self.values))
	}

	fn add_skipped(&mut self, udf: &ExtractedUdf, arguments: &BoundArguments) -> Result<(), ValueError> {
		let return_type = return_type_of(udf, &arguments.arg_types, self.context, self.rx)?;
		self.values.push(Value::none());
		self.columns.push((udf.result_column.text().to_string(), constraint_field_type(&return_type)));
		Ok(())
	}

	fn evaluate_call(&mut self, mut udf: ExtractedUdf) -> Result<(), ValueError> {
		let count = udf.arg_expressions.len();
		check_arity(&udf.callable.parameters, count, &udf.name, &udf.fragment)?;
		let arg_expressions = splice_expressions(&udf.arg_expressions, &self.spliced);
		udf.arg_expressions = arg_expressions;
		let arguments = self.bind_arguments(&udf)?;
		if !self.is_needed(&udf.guards)? {
			return self.add_skipped(&udf, &arguments);
		}
		if !udf.callable.captured.is_empty() {
			return self.run_captured(&udf, &arguments);
		}
		let return_type = self.infer_inlinable(&udf, &arguments)?;
		match return_type {
			Some(return_type) => self.splice_or_run(&udf, &arguments, &return_type),
			None => self.run_untyped(&udf, &arguments),
		}
	}

	fn bind_arguments(&self, udf: &ExtractedUdf) -> Result<BoundArguments, ValueError> {
		let session = eval_context_from_query(self.context);
		let eval_context = session.with_eval_empty();
		let layout = RowLayout::overlay(self.columns[self.first_nested_result(udf)..].iter().cloned())?;
		let count = udf.arg_expressions.len();
		let mut bound = BoundArguments {
			args: Vec::with_capacity(count),
			arg_types: Vec::with_capacity(count),
			parameter_types: Vec::with_capacity(count),
		};
		for (parameter, expression) in udf.callable.parameters.iter().zip(udf.arg_expressions.iter()) {
			let arg = RowExpr::bind(expression, &layout, &eval_context)?;
			let field_type = arg.field_type()?;
			bound.arg_types.push(argument_spec(&field_type));
			bound.parameter_types.push(parameter_type(parameter, &field_type));
			bound.args.push(arg);
		}
		Ok(bound)
	}

	fn first_nested_result(&self, udf: &ExtractedUdf) -> usize {
		self.results_before[self.results_before.len() - 1 - udf.nested_steps]
	}

	fn infer_inlinable(
		&mut self,
		udf: &ExtractedUdf,
		arguments: &BoundArguments,
	) -> Result<Option<TypeConstraint>, ValueError> {
		let mut inliner = Inliner::new(self.context, self.rx, &udf.fragment);
		let body = inliner.body(&udf.callable)?;
		if body.is_none() {
			return Ok(None);
		}
		Ok(Some(return_type_of(udf, &arguments.arg_types, self.context, self.rx)?))
	}

	fn splice_or_run(
		&mut self,
		udf: &ExtractedUdf,
		arguments: &BoundArguments,
		return_type: &TypeConstraint,
	) -> Result<(), ValueError> {
		let signature = Signature {
			parameter_types: &arguments.parameter_types,
			return_type,
		};
		match splice(udf, &signature, self.context, self.rx)? {
			Some(expression) => self.add_spliced(udf, expression),
			None => self.run_typed(udf, arguments, return_type),
		}
	}

	fn add_spliced(&mut self, udf: &ExtractedUdf, expression: Expression) -> Result<(), ValueError> {
		self.spliced.push((udf.result_column.text().to_string(), expression));
		Ok(())
	}

	fn run_typed(
		&mut self,
		udf: &ExtractedUdf,
		arguments: &BoundArguments,
		return_type: &TypeConstraint,
	) -> Result<(), ValueError> {
		let value = self.run(udf, arguments)?;
		self.add_value(udf, value, return_type)
	}

	fn run_captured(&mut self, udf: &ExtractedUdf, arguments: &BoundArguments) -> Result<(), ValueError> {
		let Ok(return_type) = return_type_of(udf, &arguments.arg_types, self.context, self.rx) else {
			return self.run_untyped(udf, arguments);
		};
		let body = compile_body(udf, &arguments.parameter_types, &return_type, self.context, self.rx)?;
		let Some(body) = body else {
			return self.run_typed(udf, arguments, &return_type);
		};
		let row = overlay_row(self.eval_arguments(udf, &arguments.args)?);
		let value = body.eval(&row, &self.context.statement)?;
		self.add_value(udf, value, &return_type)
	}

	fn run_untyped(&mut self, udf: &ExtractedUdf, arguments: &BoundArguments) -> Result<(), ValueError> {
		let value = self.run(udf, arguments)?;
		let return_type = return_type_of(udf, &arguments.arg_types, self.context, self.rx)?;
		self.add_value(udf, value, &return_type)
	}

	fn run(&mut self, udf: &ExtractedUdf, arguments: &BoundArguments) -> Result<Value, ValueError> {
		let values = self.eval_arguments(udf, &arguments.args)?;
		run_on_vm(self.rx, self.context, udf, values, &arguments.parameter_types)
	}

	fn eval_arguments(&self, udf: &ExtractedUdf, args: &[RowExpr]) -> Result<Vec<Value>, ValueError> {
		let session = eval_context_from_query(self.context);
		let eval_context = session.with_eval_empty();
		let mut values = Vec::with_capacity(args.len());
		let mut growing = self.context.symbols.memory().growing();
		let current = overlay_row(self.values[self.first_nested_result(udf)..].iter().cloned());
		for (parameter, arg) in udf.callable.parameters.iter().zip(args) {
			let value = arg.eval(&current, &self.context.statement)?;
			let field_type = arg.field_type()?;
			growing.add(&value)?;
			values.push(cast_value_to_parameter_type(&eval_context, parameter, value, &field_type)?);
		}
		Ok(values)
	}

	fn add_value(
		&mut self,
		udf: &ExtractedUdf,
		value: Value,
		return_type: &TypeConstraint,
	) -> Result<(), ValueError> {
		let session = eval_context_from_query(self.context);
		let eval_context = session.with_eval_empty();
		let value = declared_return_value(&eval_context, value, return_type, &udf.name, &udf.fragment)?;
		self.growing.add(&value)?;
		self.values.push(value);
		self.columns.push((udf.result_column.text().to_string(), constraint_field_type(return_type)));
		Ok(())
	}

	pub(crate) fn finish(
		self,
		rewritten: &[Expression],
	) -> Result<Option<(Vec<Expression>, RowLayout, Row)>, ValueError> {
		let rewritten = splice_expressions(rewritten, &self.spliced);
		Ok(Some((rewritten, RowLayout::overlay(self.columns)?, overlay_row(self.values))))
	}
}
