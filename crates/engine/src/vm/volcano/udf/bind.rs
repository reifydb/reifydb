// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::expression::Expression;
use reifydb_rql_compiler::nodes::FunctionParameter;
use reifydb_rql_evaluate::{
	expression::{context::EvalContext, udf_extract::ExtractedUdf},
	stack::{infer_return_type, strip_dollar_prefix},
	tree::row::RowExpr,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::TypeConstraint,
		value_type::{field::FieldType, type_spec::TypeSpec},
	},
};

use crate::vm::volcano::{
	query::{QueryContext, eval_context_from_query},
	udf::{fixpoint::typed_once, query_typer::QueryTyper},
	udf_inline::Inliner,
	udf_splice::splice_columns,
};

pub(crate) struct BoundUdfCall {
	pub(crate) udf: ExtractedUdf,
	pub(crate) return_type: TypeConstraint,
	pub(crate) args: Vec<RowExpr>,
	pub(crate) parameter_types: Vec<FieldType>,
}

pub(crate) struct BoundCalls {
	pub(crate) calls: Vec<BoundUdfCall>,
	pub(crate) result_types: Vec<FieldType>,
	pub(crate) spliced: Vec<(String, Expression)>,
}

pub(crate) struct Signature<'a> {
	pub(crate) parameter_types: &'a [FieldType],
	pub(crate) return_type: &'a TypeConstraint,
}

struct CallBinder<'a, 'r, 'tx> {
	context: &'a QueryContext,
	rx: &'r mut Transaction<'tx>,
	visible: Vec<(String, FieldType)>,
	bound: BoundCalls,
}

pub(crate) fn bind_calls(
	udf_calls: Vec<ExtractedUdf>,
	input_columns: &[(String, FieldType)],
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<BoundCalls, ValueError> {
	let visible = input_columns.to_vec();
	let bound = empty_calls(&udf_calls);
	let mut binder = CallBinder {
		context,
		rx,
		visible,
		bound,
	};
	for udf in udf_calls {
		binder.bind(udf)?;
	}
	Ok(binder.bound)
}

fn empty_calls(udf_calls: &[ExtractedUdf]) -> BoundCalls {
	BoundCalls {
		calls: Vec::with_capacity(udf_calls.len()),
		result_types: Vec::with_capacity(udf_calls.len()),
		spliced: Vec::new(),
	}
}

impl CallBinder<'_, '_, '_> {
	fn bind(&mut self, mut udf: ExtractedUdf) -> Result<(), ValueError> {
		let arg_expressions = splice_expressions(&udf.arg_expressions, &self.bound.spliced);
		udf.arg_expressions = arg_expressions;
		let args = self.bind_arguments(&udf)?;
		let arg_types = list_field_types(&args)?;
		let return_type = self.derive_return_type(&udf, &arg_types)?;
		let parameter_types = list_parameter_types(&udf, &arg_types);
		let call = BoundUdfCall {
			udf,
			return_type,
			args,
			parameter_types,
		};
		match self.splice_body(&call)? {
			Some(expression) => self.add_spliced(call, expression),
			None => self.add_call(call),
		}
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

	fn add_spliced(&mut self, call: BoundUdfCall, expression: Expression) {
		self.bound.spliced.push((call.udf.result_column.text().to_string(), expression));
	}

	fn add_call(&mut self, call: BoundUdfCall) {
		let result_type = constraint_field_type(&call.return_type);
		let column = result_column(&call.udf, &result_type);
		self.visible.push(column);
		self.bound.result_types.push(result_type);
		self.bound.calls.push(call);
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
	let inferred = typed_once(&udf.name, &udf.fragment, || {
		infer_return_type(
			&udf.callable,
			arg_types,
			&eval_context,
			&mut QueryTyper::new(context, rx, &udf.name, &udf.fragment),
		)
	})?;
	Ok(TypeConstraint::of(inferred.value_type).optional_if(inferred.optional))
}

pub(crate) fn splice(
	udf: &ExtractedUdf,
	signature: &Signature<'_>,
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<Option<Expression>, ValueError> {
	if udf.callable.return_type.is_some()
		|| udf.callable.parameters.iter().any(|parameter| parameter.type_constraint.is_some())
	{
		return Ok(None);
	}
	let Some(body) = Inliner::new(context, rx, &udf.fragment).body(&udf.name, &udf.callable)? else {
		return Ok(None);
	};
	let session = eval_context_from_query(context);
	if !body_fits(&body, udf, signature, &session.with_eval_empty())? {
		return Ok(None);
	}
	Inliner::new(context, rx, &udf.fragment).spliced(&udf.name, &udf.callable, udf.arg_expressions.clone())
}

fn body_fits(
	expression: &Expression,
	udf: &ExtractedUdf,
	signature: &Signature<'_>,
	eval_context: &EvalContext,
) -> Result<bool, ValueError> {
	let body_type = type_body(expression, udf, signature, eval_context)?;
	Ok(body_type == Some(constraint_field_type(signature.return_type)))
}

fn type_body(
	expression: &Expression,
	udf: &ExtractedUdf,
	signature: &Signature<'_>,
	eval_context: &EvalContext,
) -> Result<Option<FieldType>, ValueError> {
	let layout = RowLayout::overlay(
		udf.callable
			.parameters
			.iter()
			.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
			.zip(signature.parameter_types.iter().cloned()),
	)?;
	let tree = match RowExpr::bind(expression, &layout, eval_context) {
		Ok(tree) => tree,
		Err(_) => return Ok(None),
	};
	Ok(Some(tree.field_type()?))
}
