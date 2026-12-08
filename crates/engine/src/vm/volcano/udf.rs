// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::HashMap, mem::take, sync::Arc};

use arrow_array::new_empty_array;
use arrow_schema::{FieldRef, Schema, SchemaRef};
use reifydb_catalog::catalog::procedure::ResolvedProcedure;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	expression::{AliasExpression, Expression, name::display_label, reference::IdentExpression},
	interface::catalog::procedure::Procedure,
	internal_error,
	value::column::nulls::split_nulls,
};
use reifydb_evaluate::{
	error::{EvaluateError, typing_cycle_of},
	expression::{
		context::EvalContext,
		udf_extract::{ExtractedUdf, extract_udf_calls},
	},
	stack::{BodyTyper, Callable, Variable, infer_return_type, strip_dollar_prefix, widen_integers},
};
use reifydb_policy::inject_from_policies;
use reifydb_rql::{
	compiler::{CompilationResult, Compiled},
	instruction::Instruction,
	nodes::FunctionParameter,
	query::QueryPlan,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::TypeConstraint,
		frame::frame::Frame,
		value_type::{
			ValueType,
			field::{FieldType, to_field},
		},
	},
};
use tracing::instrument;

use crate::{
	error::EngineError,
	vm::{
		exec::call::{
			collect_call_result,
			return_column::{cast_value_to_parameter_type, check_arity, declared_return_value},
		},
		vm::{EMPTY_PARAMS, Vm},
		volcano::{
			compile::{Typing, plan_layout},
			layout::{RowExpr, overlay_row},
			query::{QueryContext, QueryNode, eval_context_from_query},
			udf_inline::Inliner,
			udf_splice::splice_columns,
		},
	},
};

const FIXPOINT_ROUNDS: usize = 8;
const BRANCHES_DIFFER: &str = "RUNTIME_012";

struct TypingFrame {
	name: String,
	assumed: Option<ValueType>,
	recursed: bool,
}

thread_local! {
	static TYPING: RefCell<Vec<TypingFrame>> = const { RefCell::new(Vec::new()) };
}

fn assumed_type(name: &str) -> Option<Result<ValueType, ValueError>> {
	TYPING.with(|typing| {
		let mut typing = typing.borrow_mut();
		let frame = typing.iter_mut().rev().find(|frame| frame.name == name)?;
		frame.recursed = true;
		Some(match &frame.assumed {
			Some(assumed) => Ok(assumed.clone()),
			None => Err(EvaluateError::TypingCycle {
				name: name.to_string(),
			}
			.into()),
		})
	})
}

fn assume(assumed: &ValueType) -> bool {
	TYPING.with(|typing| match typing.borrow_mut().last_mut() {
		Some(frame) => {
			frame.assumed = Some(assumed.clone());
			take(&mut frame.recursed)
		}
		None => false,
	})
}

fn in_fixpoint(name: &str) -> bool {
	TYPING.with(|typing| typing.borrow().last().is_some_and(|frame| frame.name == name && frame.assumed.is_some()))
}

fn typed_once(
	name: &str,
	fragment: &Fragment,
	mut infer: impl FnMut() -> Result<ValueType, ValueError>,
) -> Result<ValueType, ValueError> {
	if let Some(assumed) = assumed_type(name) {
		return assumed;
	}
	TYPING.with(|typing| {
		typing.borrow_mut().push(TypingFrame {
			name: name.to_string(),
			assumed: None,
			recursed: false,
		})
	});
	let result = settle(name, fragment, &mut infer);
	TYPING.with(|typing| typing.borrow_mut().pop());
	result
}

fn settle(
	name: &str,
	fragment: &Fragment,
	infer: &mut impl FnMut() -> Result<ValueType, ValueError>,
) -> Result<ValueType, ValueError> {
	let refuse = |reason: &str| -> ValueError {
		EngineError::ReturnTypeRequired {
			name: name.to_string(),
			reason: reason.to_string(),
			fragment: fragment.clone(),
		}
		.into()
	};
	let mut current = match infer() {
		Err(error) if typing_cycle_of(&error) == Some(name) => {
			return Err(refuse("a call to itself on every path"));
		}
		other => other?,
	};
	for _ in 0..FIXPOINT_ROUNDS {
		if !assume(&current) {
			return Ok(current);
		}
		let arms = match infer() {
			Err(error) if error.0.code == BRANCHES_DIFFER => {
				return Err(refuse("a call to itself whose arms never agree"));
			}
			other => other?,
		};
		let Some(next) = widen_integers(&current, &arms) else {
			return Err(refuse("a call to itself whose arms never agree"));
		};
		if next == current {
			return Ok(current);
		}
		current = next;
	}
	Err(refuse("a call to itself whose type never settles"))
}

struct BoundUdfCall {
	udf: ExtractedUdf,
	return_type: TypeConstraint,
	args: Vec<RowExpr>,
	parameter_types: Vec<FieldType>,
}

struct BoundCalls {
	calls: Vec<BoundUdfCall>,
	result_types: Vec<FieldType>,
	spliced: Vec<(String, Expression)>,
}

pub(crate) struct UdfEvalNode {
	input: Box<dyn QueryNode>,
	calls: Vec<BoundUdfCall>,
	unbound: Option<ValueError>,
	context: Arc<QueryContext>,
	layout: RowLayout,
}

impl UdfEvalNode {
	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::compile")]
	fn new(
		input: Box<dyn QueryNode>,
		udf_calls: Vec<ExtractedUdf>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<(Box<dyn QueryNode>, Vec<(String, Expression)>), ValueError> {
		for udf in &udf_calls {
			check_arity(&udf.callable.parameters, udf.arg_expressions.len(), &udf.name, &udf.fragment)?;
		}
		let mut columns: Vec<(String, FieldType)> = input
			.layout()
			.columns()
			.iter()
			.map(|column| (column.name.clone(), column.field_type.clone()))
			.collect();
		let names: Vec<String> = udf_calls.iter().map(|udf| udf.result_column.text().to_string()).collect();
		let (calls, spliced, unbound) = match bind_calls(udf_calls, &columns, &context, rx) {
			Ok(bound) => {
				let names = bound.calls.iter().map(|call| call.udf.result_column.text().to_string());
				columns.extend(names.zip(bound.result_types));
				(bound.calls, bound.spliced, None)
			}
			Err(error) if typing_cycle_of(&error).is_some() => return Err(error),
			Err(error) => {
				columns.extend(names.into_iter().map(|name| (name, FieldType::default())));
				(Vec::new(), Vec::new(), Some(error))
			}
		};
		if calls.is_empty() && unbound.is_none() {
			return Ok((input, spliced));
		}
		let node = Self {
			input,
			calls,
			unbound,
			layout: RowLayout::overlay(columns)?,
			context,
		};
		Ok((Box::new(node), spliced))
	}

	pub fn wrap_if_needed(
		input: Box<dyn QueryNode>,
		expressions: &[Expression],
		context: &Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<(Box<dyn QueryNode>, Vec<Expression>, Vec<String>), ValueError> {
		let mut counter = 0;
		let mut all_udfs = Vec::new();
		let rewritten: Vec<Expression> = expressions
			.iter()
			.map(|e| {
				let (expr, udfs) = extract_udf_calls(e, &context.symbols, &mut counter);
				let expr = named_after(e, expr, &udfs);
				all_udfs.extend(udfs);
				expr
			})
			.collect();

		if all_udfs.is_empty() {
			Ok((input, expressions.to_vec(), Vec::new()))
		} else {
			let udf_names: Vec<String> =
				all_udfs.iter().map(|u| u.result_column.text().to_string()).collect();
			let (node, spliced) = UdfEvalNode::new(input, all_udfs, context.clone(), rx)?;
			let rewritten =
				rewritten.iter().map(|expression| splice_columns(expression, &spliced)).collect();
			Ok((node, rewritten, udf_names))
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::call")]
	fn call<'a>(&self, rx: &mut Transaction<'a>, call: &BoundUdfCall, current: &Row) -> Result<Value, ValueError> {
		let mut values = Vec::with_capacity(call.args.len());
		for arg in &call.args {
			values.push((arg.eval(current, &self.context.statement)?, arg.field_type()?));
		}
		let session = eval_context_from_query(&self.context);
		let eval_ctx = session.with_eval_empty();
		let mut arguments = Vec::with_capacity(values.len());
		for ((value, argument_type), parameter) in values.into_iter().zip(call.udf.callable.parameters.iter()) {
			arguments.push(cast_value_to_parameter_type(&eval_ctx, parameter, value, &argument_type)?);
		}
		let result = run_on_vm(rx, &self.context, &call.udf, arguments, &call.parameter_types)?;
		declared_return_value(&eval_ctx, result, &call.return_type, &call.udf.name, &call.udf.fragment)
	}
}

#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::vm")]
fn run_on_vm(
	rx: &mut Transaction<'_>,
	context: &QueryContext,
	udf: &ExtractedUdf,
	arguments: Vec<Value>,
	parameter_types: &[FieldType],
) -> Result<Value, ValueError> {
	let mut symbols = context.symbols.clone();
	symbols.enter_scope();
	for (name, variable) in &udf.callable.captured {
		symbols.set(name.clone(), variable.clone(), true)?;
	}
	for ((parameter, value), field_type) in udf.callable.parameters.iter().zip(arguments).zip(parameter_types) {
		let name = strip_dollar_prefix(parameter.name.text()).to_string();
		symbols.set(name, Variable::typed_scalar(value, field_type.clone()), true)?;
	}
	let mut vm = Vm::from_services(symbols, &context.services, &EMPTY_PARAMS, context.identity);
	let mut emitted: Vec<Frame> = Vec::new();
	vm.run(&context.services, rx, &udf.callable.body, &mut emitted)?;
	Ok(returned_value(collect_call_result(&mut vm, &mut emitted)?))
}

fn returned_value(result: Variable) -> Value {
	match result {
		Variable::Scalar {
			value,
			..
		} => value,
		Variable::Rows {
			layout,
			rows,
		} => {
			let mut users = layout.user_columns();
			match (users.next(), users.next(), rows.as_slice()) {
				(Some(column), None, [row]) => row.value(column.slot),
				_ => Value::none(),
			}
		}
		_ => Value::none(),
	}
}

fn parameter_type(parameter: &FunctionParameter, argument: &FieldType) -> FieldType {
	let Some(declared) = &parameter.type_constraint else {
		return argument.clone();
	};
	let declared = declared.get_type();
	let optional = !matches!(&argument.value_type, Some(value_type) if !value_type.is_option());
	match optional && !declared.is_option() {
		true => FieldType::from(ValueType::Option(Box::new(declared))),
		false => FieldType::from(declared),
	}
}

fn return_type_of(
	udf: &ExtractedUdf,
	arg_types: &[ValueType],
	context: &QueryContext,
	rx: &mut Transaction<'_>,
	eval_ctx: &EvalContext,
) -> Result<TypeConstraint, ValueError> {
	match &udf.callable.return_type {
		Some(declared) => Ok(declared.clone()),
		None => Ok(TypeConstraint::unconstrained(typed_once(&udf.name, &udf.fragment, || {
			infer_return_type(
				&udf.callable,
				arg_types,
				eval_ctx,
				&mut QueryTyper::new(context, rx, &udf.name, &udf.fragment),
			)
		})?)),
	}
}

fn body_fits(
	expression: &Expression,
	udf: &ExtractedUdf,
	parameter_types: &[FieldType],
	return_type: &TypeConstraint,
	eval_ctx: &EvalContext,
) -> Result<bool, ValueError> {
	let layout = RowLayout::overlay(
		udf.callable
			.parameters
			.iter()
			.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
			.zip(parameter_types.iter().cloned()),
	)?;
	let tree = match RowExpr::bind(expression, &layout, eval_ctx) {
		Ok(tree) => tree,
		Err(_) => return Ok(false),
	};
	Ok(tree.field_type()? == FieldType::from(return_type.get_type()))
}

fn bind_calls(
	udf_calls: Vec<ExtractedUdf>,
	input_columns: &[(String, FieldType)],
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<BoundCalls, ValueError> {
	let session = eval_context_from_query(context);
	let eval_ctx = session.with_eval_empty();
	let mut calls = Vec::with_capacity(udf_calls.len());
	let mut visible_columns = input_columns.to_vec();
	let mut result_types = Vec::with_capacity(udf_calls.len());
	let mut spliced: Vec<(String, Expression)> = Vec::new();
	for mut udf in udf_calls {
		udf.arg_expressions =
			udf.arg_expressions.iter().map(|expression| splice_columns(expression, &spliced)).collect();
		let visible = RowLayout::overlay(visible_columns.iter().cloned())?;
		let args = udf
			.arg_expressions
			.iter()
			.map(|expression| RowExpr::bind(expression, &visible, &eval_ctx))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let arg_types = args.iter().map(RowExpr::field_type).collect::<Result<Vec<_>, ValueError>>()?;
		let value_types = arg_types
			.iter()
			.map(|field_type| field_type.value_type.clone().unwrap_or(ValueType::Any))
			.collect::<Vec<_>>();
		let return_type = return_type_of(&udf, &value_types, context, rx, &eval_ctx)?;
		let parameter_types = udf
			.callable
			.parameters
			.iter()
			.zip(&arg_types)
			.map(|(parameter, argument)| parameter_type(parameter, argument))
			.collect::<Vec<_>>();
		if let Some(expression) = splice(&udf, &parameter_types, &return_type, context, rx, &eval_ctx)? {
			spliced.push((udf.result_column.text().to_string(), expression));
			continue;
		}
		let result_type = FieldType::from(return_type.get_type());
		visible_columns.push((udf.result_column.text().to_string(), result_type.clone()));
		result_types.push(result_type);
		calls.push(BoundUdfCall {
			udf,
			return_type,
			args,
			parameter_types,
		});
	}
	Ok(BoundCalls {
		calls,
		result_types,
		spliced,
	})
}

fn splice(
	udf: &ExtractedUdf,
	parameter_types: &[FieldType],
	return_type: &TypeConstraint,
	context: &QueryContext,
	rx: &mut Transaction<'_>,
	eval_ctx: &EvalContext,
) -> Result<Option<Expression>, ValueError> {
	if udf.callable.return_type.is_some()
		|| udf.callable.parameters.iter().any(|parameter| parameter.type_constraint.is_some())
	{
		return Ok(None);
	}
	let Some(body) = Inliner::new(context, rx, &udf.fragment).body(&udf.name, &udf.callable)? else {
		return Ok(None);
	};
	if !body_fits(&body, udf, parameter_types, return_type, eval_ctx)? {
		return Ok(None);
	}
	Inliner::new(context, rx, &udf.fragment).spliced(&udf.name, &udf.callable, udf.arg_expressions.clone())
}

impl QueryNode for UdfEvalNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = self.input.next(rx, ctx)? else {
			return Ok(None);
		};
		let mut values = self.input.layout().values(&row).into_vec();
		for call in &self.calls {
			let value = self.call(rx, call, &overlay_row(values.iter().cloned()))?;
			values.push(value);
		}
		Ok(Some(overlay_row(values)))
	}
}

fn named_after(original: &Expression, rewritten: Expression, udfs: &[ExtractedUdf]) -> Expression {
	if udfs.is_empty() || matches!(original, Expression::Alias(_)) {
		return rewritten;
	}
	let label = display_label(original);
	Expression::Alias(AliasExpression {
		alias: IdentExpression(label.clone()),
		expression: Box::new(rewritten),
		fragment: label,
	})
}

pub(crate) fn evaluate_udfs_no_input(
	expressions: &[Expression],
	ctx: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<Option<(Vec<Expression>, RowLayout, Row)>, ValueError> {
	let mut counter = 0;
	let mut all_udfs = Vec::new();
	let rewritten: Vec<Expression> = expressions
		.iter()
		.map(|e| {
			let (expr, udfs) = extract_udf_calls(e, &ctx.symbols, &mut counter);
			let expr = named_after(e, expr, &udfs);
			all_udfs.extend(udfs);
			expr
		})
		.collect();

	if all_udfs.is_empty() {
		return Ok(None);
	}

	let session = eval_context_from_query(ctx);
	let no_columns = RowLayout::empty();
	let mut columns = Vec::with_capacity(all_udfs.len());
	let mut values = Vec::with_capacity(all_udfs.len());
	let mut spliced: Vec<(String, Expression)> = Vec::new();

	for mut udf in all_udfs {
		check_arity(&udf.callable.parameters, udf.arg_expressions.len(), &udf.name, &udf.fragment)?;
		udf.arg_expressions =
			udf.arg_expressions.iter().map(|expression| splice_columns(expression, &spliced)).collect();
		let eval_ctx = session.with_eval_empty();
		let mut args = Vec::with_capacity(udf.arg_expressions.len());
		let mut arg_types = Vec::with_capacity(udf.arg_expressions.len());
		let mut parameter_types = Vec::with_capacity(udf.arg_expressions.len());
		for (parameter, expression) in udf.callable.parameters.iter().zip(udf.arg_expressions.iter()) {
			let arg = RowExpr::bind(expression, &no_columns, &eval_ctx)?;
			let field_type = arg.field_type()?;
			arg_types.push(field_type.value_type.clone().unwrap_or(ValueType::Any));
			parameter_types.push(parameter_type(parameter, &field_type));
			args.push(arg);
		}

		let inlinable = Inliner::new(ctx, rx, &udf.fragment).body(&udf.name, &udf.callable)?.is_some();
		let return_type = match inlinable {
			true => Some(return_type_of(&udf, &arg_types, ctx, rx, &eval_ctx)?),
			false => None,
		};
		if let Some(return_type) = &return_type
			&& let Some(expression) = splice(&udf, &parameter_types, return_type, ctx, rx, &eval_ctx)?
		{
			spliced.push((udf.result_column.text().to_string(), expression));
			continue;
		}
		let mut arguments = Vec::with_capacity(args.len());
		for (parameter, arg) in udf.callable.parameters.iter().zip(&args) {
			let value = arg.eval(&overlay_row(Vec::new()), &ctx.statement)?;
			arguments.push(cast_value_to_parameter_type(&eval_ctx, parameter, value, &arg.field_type()?)?);
		}
		let value = run_on_vm(rx, ctx, &udf, arguments, &parameter_types)?;
		let return_type = match return_type {
			Some(return_type) => return_type,
			None => return_type_of(&udf, &arg_types, ctx, rx, &eval_ctx)?,
		};
		values.push(declared_return_value(&eval_ctx, value, &return_type, &udf.name, &udf.fragment)?);
		columns.push((udf.result_column.text().to_string(), FieldType::from(return_type.get_type())));
	}

	let rewritten = rewritten.iter().map(|expression| splice_columns(expression, &spliced)).collect();
	Ok(Some((rewritten, RowLayout::overlay(columns)?, overlay_row(values))))
}

struct QueryTyper<'t, 'r, 'tx> {
	context: &'t QueryContext,
	rx: &'r mut Transaction<'tx>,
	typing: Typing<'t>,
	active: Vec<String>,
}

impl<'t, 'r, 'tx> QueryTyper<'t, 'r, 'tx> {
	fn new(context: &'t QueryContext, rx: &'r mut Transaction<'tx>, name: &'t str, fragment: &'t Fragment) -> Self {
		Self {
			context,
			rx,
			typing: Typing {
				name,
				fragment,
			},
			active: Vec::new(),
		}
	}

	fn catalog_procedure(&mut self, procedure: &Procedure, name: &Fragment) -> Result<SchemaRef, ValueError> {
		if let Some(declared) = procedure.return_type() {
			return Ok(frame([(name.text().to_string(), FieldType::from(declared.get_type()))]));
		}
		if let Some(handler) = procedure.handler_name() {
			return self.routine_output(handler);
		}
		let Some(body) = procedure.body() else {
			return Err(internal_error!("procedure {} has neither a handler nor a body", name.text()));
		};
		if self.active.iter().any(|active| active == name.text()) {
			return Ok(frame([(name.text().to_string(), FieldType::default())]));
		}
		let context = self.context;
		let compiled = context.services.compiler.compile_with_policy(self.rx, body, inject_from_policies)?;
		let CompilationResult::Ready(compiled) = compiled else {
			return Err(internal_error!("procedure {} needs incremental compilation", name.text()));
		};
		let callable = Callable {
			parameters: procedure
				.params()
				.iter()
				.map(|param| FunctionParameter {
					name: Fragment::internal(&param.name),
					type_constraint: Some(param.param_type.clone()),
				})
				.collect(),
			body: joined(&compiled),
			captured: HashMap::new(),
			return_type: None,
		};
		let arguments: Vec<ValueType> =
			procedure.params().iter().map(|param| param.param_type.get_type()).collect();
		let session = eval_context_from_query(context);
		self.active.push(name.text().to_string());
		let result = infer_return_type(&callable, &arguments, &session.with_eval_empty(), self);
		self.active.pop();
		Ok(frame([(name.text().to_string(), FieldType::from(result?))]))
	}

	fn routine_output(&mut self, name: &str) -> Result<SchemaRef, ValueError> {
		match self.context.services.routines.get_procedure(name) {
			Some(procedure) => match procedure.output() {
				Some(output) => Ok(frame(output
					.into_iter()
					.map(|(name, value_type)| (name, FieldType::from(value_type))))),
				None => Err(self
					.typing
					.refuse(&format!("the procedure {name}, which declares no output"))),
			},
			None => Err(internal_error!("procedure handler {} has no registered implementation", name)),
		}
	}
}

impl BodyTyper for QueryTyper<'_, '_, '_> {
	fn query(&mut self, plan: &QueryPlan, variables: &[(String, Variable)]) -> Result<SchemaRef, ValueError> {
		let mut context = self.context.clone();
		context.symbols.enter_scope();
		for (name, variable) in variables {
			context.symbols.set(name.clone(), variable.clone(), true)?;
		}
		let layout = plan_layout(plan.clone(), self.rx, Arc::new(context), &self.typing)?;
		Ok(frame(layout.columns().iter().map(|column| (column.name.clone(), column.field_type.clone()))))
	}

	fn procedure(&mut self, name: &Fragment, arguments: &[FieldRef]) -> Result<Option<SchemaRef>, ValueError> {
		let found = {
			let mut tx = self.rx.reborrow();
			self.context.services.catalog.find_procedure_by_qualified_name(&mut tx, name.text())?
		};
		match found {
			Some(ResolvedProcedure::Local(procedure)) | Some(ResolvedProcedure::Test(procedure)) => {
				self.catalog_procedure(&procedure, name).map(Some)
			}
			#[cfg(not(reifydb_single_threaded))]
			Some(ResolvedProcedure::Remote {
				..
			}) => Err(self.typing.refuse(&format!("the remote procedure {}", name.text()))),
			#[cfg(reifydb_single_threaded)]
			Some(ResolvedProcedure::Remote {
				..
			}) => Ok(None),
			None if self.context.services.routines.get_procedure(name.text()).is_some() => {
				self.routine_output(name.text()).map(Some)
			}
			None => match self.context.services.routines.get_generator_function(name.text()) {
				Some(function) => {
					let types = arguments
						.iter()
						.map(|field| {
							let column =
								(field.clone(), new_empty_array(field.data_type()));
							Ok((
								ColumnView::try_from(&split_nulls(column)?.0)?
									.get_type(),
								field.is_nullable(),
							))
						})
						.collect::<Result<Vec<_>, ValueError>>()?;
					let output = function.generate_output(name, &types);
					Ok(Some(frame(output
						.into_iter()
						.map(|(name, value_type)| (name, FieldType::from(value_type))))))
				}
				None if self.context.services.routines.get_function(name.text()).is_none() => {
					Err(EngineError::UnknownCallable {
						name: name.text().to_string(),
						fragment: name.clone(),
					}
					.into())
				}
				None => Ok(None),
			},
		}
	}

	fn statement(&mut self, instruction: &Instruction) -> ValueError {
		let text = format!("{instruction:?}");
		let kind = text.split(|c: char| !c.is_alphanumeric()).next().unwrap_or_default();
		self.typing.refuse(&format!("the statement {kind}"))
	}

	fn subject(&self) -> Fragment {
		self.typing.fragment.clone()
	}

	fn widens_integers(&self) -> bool {
		self.active.is_empty() && in_fixpoint(self.typing.name)
	}
}

fn frame(columns: impl IntoIterator<Item = (String, FieldType)>) -> SchemaRef {
	Arc::new(Schema::new(
		columns.into_iter().map(|(name, field_type)| to_field(&name, &field_type)).collect::<Vec<_>>(),
	))
}

fn joined(compiled: &[Compiled]) -> Vec<Instruction> {
	let mut body = Vec::new();
	for (index, statement) in compiled.iter().enumerate() {
		let offset = body.len();
		let last = index + 1 == compiled.len();
		for instruction in &statement.instructions {
			body.push(match instruction.clone() {
				Instruction::Halt if !last => Instruction::Nop,
				Instruction::Jump(addr) => Instruction::Jump(addr + offset),
				Instruction::JumpIfFalsePop(addr) => Instruction::JumpIfFalsePop(addr + offset),
				Instruction::JumpIfTruePop(addr) => Instruction::JumpIfTruePop(addr + offset),
				Instruction::Break {
					exit_scopes,
					addr,
				} => Instruction::Break {
					exit_scopes,
					addr: addr + offset,
				},
				Instruction::Continue {
					exit_scopes,
					addr,
				} => Instruction::Continue {
					exit_scopes,
					addr: addr + offset,
				},
				Instruction::ForNext {
					variable_name,
					addr,
				} => Instruction::ForNext {
					variable_name,
					addr: addr + offset,
				},
				other => other,
			});
		}
	}
	body
}
