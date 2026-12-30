// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_rql_evaluate::{
	expression::{
		context::EvalContext,
		udf_extract::{ExtractedCondition, ExtractedStep, ExtractedUdf},
	},
	stack::{BodyTyper, infer_return_type, strip_dollar_prefix},
	tree::row::RowExpr,
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::nodes::FunctionParameter;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::TypeConstraint,
		value_type::{field::FieldType, type_spec::TypeSpec},
	},
};

use crate::vm::volcano::{
	query::{QueryContext, eval_context_from_query},
	udf::{
		body::CompiledBody,
		guard::{BoundGuard, bind_guards},
		query_typer::QueryTyper,
	},
	udf_inline::{Inliner, owed::Owed, stepped::Steps},
	udf_splice::splice_columns,
};

pub(crate) struct BoundUdfCall {
	pub(crate) udf: ExtractedUdf,
	pub(crate) return_type: TypeConstraint,
	pub(crate) args: Vec<RowExpr>,
	pub(crate) body: Option<CompiledBody>,
	pub(crate) parameter_types: Vec<FieldType>,
}

pub(crate) struct BoundCondition {
	pub(crate) condition: ExtractedCondition,
	pub(crate) value: RowExpr,
}

pub(crate) enum BoundWork {
	Condition(BoundCondition),
	Call(BoundUdfCall),
}

pub(crate) struct BoundStep {
	pub(crate) work: BoundWork,
	pub(crate) guards: Vec<BoundGuard>,
}

pub(crate) struct BoundSteps {
	pub(crate) steps: Vec<BoundStep>,
	pub(crate) result_types: Vec<FieldType>,
	pub(crate) spliced: Vec<(String, Expression)>,
}

pub(crate) struct Signature<'a> {
	pub(crate) parameter_types: &'a [FieldType],
	pub(crate) return_type: &'a TypeConstraint,
}

struct StepBinder<'a, 'r, 'tx> {
	context: &'a QueryContext,
	rx: &'r mut Transaction<'tx>,
	visible: Vec<(String, FieldType)>,
	bound: BoundSteps,
}

pub(crate) fn bind_steps(
	steps: Vec<ExtractedStep>,
	rewritten: &[Expression],
	input_columns: &[(String, FieldType)],
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<BoundSteps, ValueError> {
	let bound = empty_steps(&steps);
	let mut binder = StepBinder {
		context,
		rx,
		visible: input_columns.to_vec(),
		bound,
	};
	for step in steps {
		binder.bind(step)?;
	}
	binder.splice_bodies(rewritten, input_columns)?;
	binder.splice_unread_conditions();
	for step in &mut binder.bound.steps {
		let guards = match &step.work {
			BoundWork::Condition(bound) => &bound.condition.guards,
			BoundWork::Call(call) => &call.udf.guards,
		};
		step.guards = bind_guards(guards, &binder.visible)?;
	}
	Ok(binder.bound)
}

fn empty_steps(steps: &[ExtractedStep]) -> BoundSteps {
	BoundSteps {
		steps: Vec::with_capacity(steps.len()),
		result_types: Vec::with_capacity(steps.len()),
		spliced: Vec::new(),
	}
}

impl StepBinder<'_, '_, '_> {
	fn bind(&mut self, step: ExtractedStep) -> Result<(), ValueError> {
		match step {
			ExtractedStep::Condition(condition) => self.bind_condition(condition),
			ExtractedStep::Call(udf) => self.bind_call(udf),
		}
	}

	fn bind_condition(&mut self, mut condition: ExtractedCondition) -> Result<(), ValueError> {
		condition.expression = splice_columns(&condition.expression, &self.bound.spliced);
		let session = eval_context_from_query(self.context);
		let visible = RowLayout::overlay(self.visible.iter().cloned())?;
		let value = RowExpr::bind(&condition.expression, &visible, &session.with_eval_empty())?;
		let result_type = value.field_type()?;
		self.visible.push((condition.result_column.text().to_string(), result_type.clone()));
		self.bound.result_types.push(result_type);
		self.bound.steps.push(BoundStep {
			work: BoundWork::Condition(BoundCondition {
				condition,
				value,
			}),
			guards: Vec::new(),
		});
		Ok(())
	}

	fn splice_unread_conditions(&mut self) {
		if self.bound.steps.iter().any(|step| matches!(step.work, BoundWork::Call(_))) {
			return;
		}
		let mut conditions: Vec<(String, Expression)> = Vec::with_capacity(self.bound.steps.len());
		for step in self.bound.steps.drain(..) {
			if let BoundWork::Condition(bound) = step.work {
				let expression = splice_columns(&bound.condition.expression, &conditions);
				conditions.push((bound.condition.result_column.text().to_string(), expression));
			}
		}
		self.bound.result_types.clear();
		for (_, expression) in &mut self.bound.spliced {
			*expression = splice_columns(expression, &conditions);
		}
		self.bound.spliced.extend(conditions);
	}

	fn bind_call(&mut self, mut udf: ExtractedUdf) -> Result<(), ValueError> {
		let arg_expressions = splice_expressions(&udf.arg_expressions, &self.bound.spliced);
		udf.arg_expressions = arg_expressions;
		let args = self.bind_arguments(&udf)?;
		let arg_types = list_field_types(&args)?;
		let return_type = self.derive_return_type(&udf, &arg_types)?;
		let parameter_types = list_parameter_types(&udf, &arg_types);
		let mut call = BoundUdfCall {
			body: None,
			udf,
			return_type,
			args,
			parameter_types,
		};
		if let Some(expression) = self.splice_body(&call)? {
			self.add_spliced(call, expression);
			return Ok(());
		}
		call.body = compile_body(&call.udf, &call.parameter_types, &call.return_type, self.context, self.rx)?;
		self.add_call(call);
		Ok(())
	}

	fn bind_arguments(&self, udf: &ExtractedUdf) -> Result<Vec<RowExpr>, ValueError> {
		let session = eval_context_from_query(self.context);
		let eval_context = session.with_eval_empty();
		let visible = RowLayout::overlay(self.visible.iter().cloned())?;
		udf.arg_expressions
			.iter()
			.map(|expression| RowExpr::bind(expression, &visible, &eval_context))
			.collect()
	}

	fn derive_return_type(
		&mut self,
		udf: &ExtractedUdf,
		arg_types: &[FieldType],
	) -> Result<TypeConstraint, ValueError> {
		let arguments = list_argument_specs(arg_types);
		return_type_of(udf, &arguments, self.context, self.rx)
	}

	fn splice_body(&mut self, call: &BoundUdfCall) -> Result<Option<Expression>, ValueError> {
		let signature = Signature {
			parameter_types: &call.parameter_types,
			return_type: &call.return_type,
		};
		splice(&call.udf, &signature, self.context, self.rx)
	}

	fn splice_bodies(
		&mut self,
		rewritten: &[Expression],
		input_columns: &[(String, FieldType)],
	) -> Result<(), ValueError> {
		if !self.bound.steps.iter().any(|step| matches!(step.work, BoundWork::Call(_))) {
			return Ok(());
		}
		let session = eval_context_from_query(self.context);
		let eval_context = session.with_eval_empty();
		let input = RowLayout::overlay(input_columns.iter().cloned())?;
		let mut owed = Owed::new(&[]);
		let mut spliced = Vec::with_capacity(self.bound.steps.len());
		for step in &self.bound.steps {
			let call = match &step.work {
				BoundWork::Call(call) => call,
				BoundWork::Condition(bound) => {
					let expression = splice_columns(&bound.condition.expression, &spliced);
					spliced.push((bound.condition.result_column.text().to_string(), expression));
					continue;
				}
			};
			let udf = &call.udf;
			let arguments = splice_expressions(&udf.arg_expressions, &spliced);
			let body = match call.body {
				Some(_) => Inliner::new(self.context, self.rx, &udf.fragment)
					.spliced(&udf.callable, arguments)?,
				None => None,
			};
			let Some(body) = body else {
				return Ok(());
			};
			if bind_exact(&body, &input, &call.return_type, &eval_context)?.is_none() {
				return Ok(());
			}
			owed.add(&body);
			spliced.push((udf.result_column.text().to_string(), body));
		}
		let rewritten = splice_expressions(&splice_expressions(rewritten, &self.bound.spliced), &spliced);
		let is_bindable = rewritten.iter().all(|e| RowExpr::bind(e, &input, &eval_context).is_ok());
		if is_bindable && owed.settle(rewritten.iter().map(unnamed)) {
			self.bound.steps.clear();
			self.bound.result_types.clear();
			for (_, expression) in &mut self.bound.spliced {
				*expression = splice_columns(expression, &spliced);
			}
			self.bound.spliced.extend(spliced);
		}
		Ok(())
	}

	fn add_spliced(&mut self, call: BoundUdfCall, expression: Expression) {
		self.bound.spliced.push((call.udf.result_column.text().to_string(), expression));
	}

	fn add_call(&mut self, call: BoundUdfCall) {
		let result_type = constraint_field_type(&call.return_type);
		let column = result_column(&call.udf, &result_type);
		self.visible.push(column);
		self.bound.result_types.push(result_type);
		self.bound.steps.push(BoundStep {
			work: BoundWork::Call(call),
			guards: Vec::new(),
		});
	}
}

fn unnamed(expression: &Expression) -> &Expression {
	match expression {
		Expression::Alias(alias) => &alias.expression,
		other => other,
	}
}

fn list_field_types(args: &[RowExpr]) -> Result<Vec<FieldType>, ValueError> {
	args.iter().map(RowExpr::field_type).collect()
}

fn list_argument_specs(arg_types: &[FieldType]) -> Vec<TypeSpec> {
	arg_types.iter().map(argument_spec).collect()
}

fn list_parameter_types(udf: &ExtractedUdf, arg_types: &[FieldType]) -> Vec<FieldType> {
	let count = arg_types.len();
	let mut types = Vec::with_capacity(count);
	let parameters = udf.callable.parameters.iter();
	for (parameter, argument) in parameters.zip(arg_types) {
		add_parameter_type(&mut types, parameter, argument);
	}
	types
}

fn add_parameter_type(types: &mut Vec<FieldType>, parameter: &FunctionParameter, argument: &FieldType) {
	let accepted = parameter_type(parameter, argument);
	types.push(accepted);
}

fn result_column(udf: &ExtractedUdf, result_type: &FieldType) -> (String, FieldType) {
	(udf.result_column.text().to_string(), result_type.clone())
}

pub(crate) fn splice_expressions(expressions: &[Expression], spliced: &[(String, Expression)]) -> Vec<Expression> {
	expressions.iter().map(|expression| splice_columns(expression, spliced)).collect()
}

pub(crate) fn parameter_type(parameter: &FunctionParameter, argument: &FieldType) -> FieldType {
	let Some(declared) = &parameter.type_constraint else {
		return argument.clone();
	};
	FieldType {
		optional: argument.optional || declared.is_optional(),
		..FieldType::from(declared.get_type())
	}
}

pub(crate) fn constraint_field_type(constraint: &TypeConstraint) -> FieldType {
	FieldType {
		optional: constraint.is_optional(),
		..FieldType::from(constraint.get_type())
	}
}

pub(crate) fn argument_spec(field_type: &FieldType) -> TypeSpec {
	TypeSpec {
		value_type: field_type.value_type.clone(),
		optional: field_type.optional,
	}
}

pub(crate) fn return_type_of(
	udf: &ExtractedUdf,
	arg_types: &[TypeSpec],
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<TypeConstraint, ValueError> {
	if let Some(declared) = &udf.callable.return_type {
		return Ok(declared.clone());
	}
	let session = eval_context_from_query(context);
	let eval_context = session.with_eval_empty();
	let mut typer = QueryTyper::new(context, rx, &udf.name, &udf.fragment);
	typer.enter(context.symbols.callee(&udf.fragment), &udf.fragment)?;
	let inferred = infer_return_type(&udf.callable, arg_types, &eval_context, &mut typer)?;
	Ok(TypeConstraint::of(inferred.value_type).optional_if(inferred.optional))
}

pub(crate) fn splice(
	udf: &ExtractedUdf,
	signature: &Signature<'_>,
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<Option<Expression>, ValueError> {
	if !udf.callable.captured.is_empty() || has_declared_types(udf) {
		return Ok(None);
	}
	let Some(body) = Inliner::new(context, rx, &udf.fragment).body(&udf.callable)? else {
		return Ok(None);
	};
	let session = eval_context_from_query(context);
	if bind_body(&body, udf, signature, &session.with_eval_empty())?.is_none() {
		return Ok(None);
	}
	Inliner::new(context, rx, &udf.fragment).spliced(&udf.callable, udf.arg_expressions.clone())
}

pub(crate) fn compile_body(
	udf: &ExtractedUdf,
	parameter_types: &[FieldType],
	return_type: &TypeConstraint,
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<Option<CompiledBody>, ValueError> {
	if has_declared_types(udf) {
		return Ok(None);
	}
	let merged = Inliner::new(context, rx, &udf.fragment).body(&udf.callable)?;
	let stepped = match merged {
		Some(result) => Some(Steps::new().finish(result)),
		None => Inliner::new(context, rx, &udf.fragment).stepped(&udf.callable)?,
	};
	let Some(stepped) = stepped else {
		return Ok(None);
	};
	let parameters = udf
		.callable
		.parameters
		.iter()
		.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
		.zip(parameter_types.iter().cloned())
		.collect();
	let signature = Signature {
		parameter_types,
		return_type,
	};
	let session = eval_context_from_query(context);
	CompiledBody::bind(&stepped, parameters, &signature, &session.with_eval_empty())
}

fn has_declared_types(udf: &ExtractedUdf) -> bool {
	udf.callable.return_type.is_some()
		|| udf.callable.parameters.iter().any(|parameter| parameter.type_constraint.is_some())
}

fn bind_body(
	expression: &Expression,
	udf: &ExtractedUdf,
	signature: &Signature<'_>,
	eval_context: &EvalContext,
) -> Result<Option<RowExpr>, ValueError> {
	let layout = RowLayout::overlay(
		udf.callable
			.parameters
			.iter()
			.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
			.zip(signature.parameter_types.iter().cloned()),
	)?;
	bind_exact(expression, &layout, signature.return_type, eval_context)
}

fn bind_exact(
	expression: &Expression,
	layout: &RowLayout,
	return_type: &TypeConstraint,
	eval_context: &EvalContext,
) -> Result<Option<RowExpr>, ValueError> {
	let tree = match RowExpr::bind(expression, layout, eval_context) {
		Ok(tree) => tree,
		Err(_) => return Ok(None),
	};
	let is_exact = tree.field_type()? == constraint_field_type(return_type);
	Ok(is_exact.then_some(tree))
}
