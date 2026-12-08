// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::HashMap, mem::take, sync::Arc};

use arrow_array::{ArrayRef, new_empty_array};
use arrow_schema::{FieldRef, Schema, SchemaRef};
use reifydb_catalog::catalog::procedure::ResolvedProcedure;
use reifydb_codec::row::view::Row;
use reifydb_core::{
	expression::{AliasExpression, Expression, name::display_label, reference::IdentExpression},
	interface::catalog::procedure::Procedure,
	internal_error,
	value::{
		batch::{
			batch,
			scalar::{is_scalar, scalar_value},
		},
		column::{factory::none, nulls::split_nulls},
	},
};
use reifydb_evaluate::{
	error::{EvaluateError, typing_cycle_of},
	expression::{
		context::EvalContext,
		udf_extract::{ExtractedUdf, extract_udf_calls},
	},
	stack::{
		BodyTyper, Callable, SymbolTable, Variable, infer_return_type, strip_dollar_prefix, widen_integers,
	},
	tree::ResolvedExpr,
};
use reifydb_policy::inject_from_policies;
use reifydb_routine_abi::registry::Routines;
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
		system_columns::user_columns,
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};
use tracing::instrument;

use crate::{
	error::EngineError,
	vm::{
		exec::call::{
			collect_call_result,
			return_column::{
				cast_to_declared_return_type, cast_to_parameter_type, check_arity,
				declared_return_column,
			},
		},
		vm::{EMPTY_PARAMS, UdfCall, Vm},
		volcano::{
			border::collect_batch,
			compile::{Typing, plan_layout},
			layout::{RowExpr, RowLayout, overlay_row},
			query::{QueryContext, QueryNode, eval_context_from_query},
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
	TYPING.with(|typing| {
		typing.borrow().last().is_some_and(|frame| frame.name == name && frame.assumed.is_some())
	})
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
	arg_layout: RowLayout,
	vectorizable: bool,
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
	pub fn new(
		input: Box<dyn QueryNode>,
		udf_calls: Vec<ExtractedUdf>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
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
		let (calls, result_types, unbound) = match bind_calls(udf_calls, &columns, &context, rx) {
			Ok((calls, types)) => (calls, types, None),
			Err(error) if typing_cycle_of(&error).is_some() => return Err(error),
			Err(error) => (Vec::new(), vec![FieldType::default(); names.len()], Some(error)),
		};
		columns.extend(names.into_iter().zip(result_types));
		Ok(Self {
			input,
			calls,
			unbound,
			layout: RowLayout::overlay(columns)?,
			context,
		})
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
			Ok((Box::new(UdfEvalNode::new(input, all_udfs, context.clone(), rx)?), rewritten, udf_names))
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::call")]
	fn call<'a>(&self, rx: &mut Transaction<'a>, call: &BoundUdfCall, current: &Row) -> Result<Value, ValueError> {
		let mut values = Vec::with_capacity(call.args.len());
		for arg in &call.args {
			values.push(arg.eval(current, &self.context.statement)?);
		}
		let arguments = collect_batch(&call.arg_layout, &[overlay_row(values)])?;
		let session = eval_context_from_query(&self.context);
		let eval_ctx = session.with_eval(arguments.clone(), 1);
		let mut arg_columns = Vec::with_capacity(call.args.len());
		for ((field, array), parameter) in arguments
			.schema_ref()
			.fields()
			.iter()
			.zip(arguments.columns())
			.zip(call.udf.callable.parameters.iter())
		{
			arg_columns.push(cast_to_parameter_type(&eval_ctx, parameter, (field.clone(), array.clone()))?);
		}
		let result = match call.vectorizable {
			true => Self::run_vectorized(rx, &self.context, &eval_ctx, call, &arg_columns, 1)?,
			false => Self::run_scalar(rx, &self.context, &eval_ctx, call, &arg_columns, 1)?,
		};
		Ok(ColumnView::try_from(&result)?.get_value(0))
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::vectorized")]
	fn run_vectorized<'a>(
		rx: &mut Transaction<'a>,
		stored_ctx: &QueryContext,
		eval_ctx: &EvalContext,
		call: &BoundUdfCall,
		arg_columns: &[(FieldRef, ArrayRef)],
		row_count: usize,
	) -> Result<(FieldRef, ArrayRef), ValueError> {
		let udf = &call.udf;
		let mut func_symbols = stored_ctx.symbols.clone();
		func_symbols.enter_scope();

		for (cap_name, cap_var) in &udf.callable.captured {
			func_symbols.set(cap_name.clone(), cap_var.clone(), true)?;
		}

		for (param, arg_col) in udf.callable.parameters.iter().zip(arg_columns.iter()) {
			let param_name = strip_dollar_prefix(param.name.text()).to_string();
			let col_var = Variable::columns(batch(vec![arg_col.clone()])?);
			func_symbols.set(param_name, col_var, true)?;
		}

		let mut vm = Vm::with_batch_size_from_services(
			func_symbols,
			row_count,
			UdfCall {
				fragment: udf.fragment.clone(),
				return_type: udf.callable.return_type.clone(),
			},
			&stored_ctx.services,
			&EMPTY_PARAMS,
			stored_ctx.identity,
		);
		let mut func_result: Vec<Frame> = Vec::new();
		vm.run(&stored_ctx.services, rx, &udf.callable.body, &mut func_result)?;

		let result_var = collect_call_result(&mut vm, &mut func_result);
		let first = match &result_var {
			Variable::Columns {
				batch: c,
				..
			} => user_columns(c).next().map(|(field, array)| (field.clone(), array.clone())),
			_ => None,
		};
		let column = first.unwrap_or_else(|| none(udf.result_column.text(), row_count));
		cast_to_declared_return_type(
			eval_ctx,
			&ColumnView::try_from(&column)?,
			&call.return_type,
			&udf.name,
			&udf.fragment,
		)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::scalar")]
	fn run_scalar<'a>(
		rx: &mut Transaction<'a>,
		stored_ctx: &QueryContext,
		eval_ctx: &EvalContext,
		call: &BoundUdfCall,
		arg_columns: &[(FieldRef, ArrayRef)],
		row_count: usize,
	) -> Result<(FieldRef, ArrayRef), ValueError> {
		let udf = &call.udf;
		let mut results: Vec<Value> = Vec::with_capacity(row_count);
		let arg_views = arg_columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
		let mut func_symbols = stored_ctx.symbols.clone();

		for row_idx in 0..row_count {
			func_symbols.enter_scope();

			for (cap_name, cap_var) in &udf.callable.captured {
				func_symbols.set(cap_name.clone(), cap_var.clone(), true)?;
			}

			for (param, arg_col) in udf.callable.parameters.iter().zip(arg_views.iter()) {
				let param_name = strip_dollar_prefix(param.name.text()).to_string();
				let value = arg_col.get_value(row_idx);
				func_symbols.set(param_name, Variable::scalar(value), true)?;
			}

			let mut vm = Vm::from_services(
				func_symbols,
				&stored_ctx.services,
				&EMPTY_PARAMS,
				stored_ctx.identity,
			);
			let mut func_result: Vec<Frame> = Vec::new();
			vm.run(&stored_ctx.services, rx, &udf.callable.body, &mut func_result)?;
			let result_var = collect_call_result(&mut vm, &mut func_result);
			let result = match result_var {
				Variable::Columns {
					batch: c,
				} if is_scalar(&c) => scalar_value(&c)?,
				_ => Value::none(),
			};

			func_symbols = vm.symbols;
			let _ = func_symbols.exit_scope();
			results.push(result);
		}

		declared_return_column(eval_ctx, results, &call.return_type, &udf.name, &udf.fragment)
	}
}

fn bind_calls(
	udf_calls: Vec<ExtractedUdf>,
	input_columns: &[(String, FieldType)],
	context: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<(Vec<BoundUdfCall>, Vec<FieldType>), ValueError> {
	let session = eval_context_from_query(context);
	let eval_ctx = session.with_eval_empty();
	let mut calls = Vec::with_capacity(udf_calls.len());
	let mut visible_columns = input_columns.to_vec();
	let mut result_types = Vec::with_capacity(udf_calls.len());
	for udf in udf_calls {
		let visible = RowLayout::overlay(visible_columns.iter().cloned())?;
		let args = udf
			.arg_expressions
			.iter()
			.map(|expression| RowExpr::bind(expression, &visible, &eval_ctx))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let arg_types = args.iter().map(RowExpr::field_type).collect::<Result<Vec<_>, ValueError>>()?;
		let return_type = match &udf.callable.return_type {
			Some(declared) => declared.clone(),
			None => {
				let value_types = arg_types
					.iter()
					.map(|field_type| field_type.value_type.clone().unwrap_or(ValueType::Any))
					.collect::<Vec<_>>();
				TypeConstraint::unconstrained(typed_once(&udf.name, &udf.fragment, || {
					infer_return_type(
						&udf.callable,
						&value_types,
						&eval_ctx,
						&mut QueryTyper::new(context, rx, &udf.name, &udf.fragment),
					)
				})?)
			}
		};
		let result_type = FieldType::from(return_type.get_type());
		let arg_layout = RowLayout::overlay(args.iter().map(|arg| arg.name().to_string()).zip(arg_types))?;
		let vectorizable = is_vectorizable(&udf.callable.body, &context.services.routines, &context.symbols);
		visible_columns.push((udf.result_column.text().to_string(), result_type.clone()));
		result_types.push(result_type);
		calls.push(BoundUdfCall {
			udf,
			return_type,
			args,
			arg_layout,
			vectorizable,
		});
	}
	Ok((calls, result_types))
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

fn returns_void_early(instructions: &[Instruction]) -> bool {
	instructions.iter().enumerate().any(|(idx, instr)| {
		matches!(instr, Instruction::ReturnVoid)
			&& instructions[idx + 1..].iter().any(|rest| !matches!(rest, Instruction::Halt))
	})
}

pub(crate) fn is_vectorizable(instructions: &[Instruction], routines: &Routines, symbols: &SymbolTable) -> bool {
	if returns_void_early(instructions) {
		return false;
	}

	instructions.iter().all(|instr| {
		if let Instruction::Call {
			name,
			..
		} = instr
		{
			return runs_over_columns(name.text(), routines, symbols);
		}
		matches!(
			instr,
			Instruction::PushConst(_)
				| Instruction::PushNone | Instruction::Pop
				| Instruction::Dup | Instruction::LoadVar(_)
				| Instruction::StoreVar(_) | Instruction::DeclareVar(_)
				| Instruction::FieldAccess { .. }
				| Instruction::Add | Instruction::Sub
				| Instruction::Mul | Instruction::Div
				| Instruction::Rem | Instruction::Negate
				| Instruction::LogicNot | Instruction::CmpEq
				| Instruction::CmpNe | Instruction::CmpLt
				| Instruction::CmpLe | Instruction::CmpGt
				| Instruction::CmpGe | Instruction::LogicAnd
				| Instruction::LogicOr | Instruction::LogicXor
				| Instruction::Between | Instruction::InList { .. }
				| Instruction::Cast(_) | Instruction::Jump(_)
				| Instruction::JumpIfFalsePop(_)
				| Instruction::JumpIfTruePop(_)
				| Instruction::EnterScope(_) | Instruction::ExitScope
				| Instruction::ReturnValue | Instruction::ReturnVoid
				| Instruction::DefineFunction(_)
				| Instruction::DefineClosure(_)
				| Instruction::Nop | Instruction::Halt
		)
	})
}

fn runs_over_columns(name: &str, routines: &Routines, symbols: &SymbolTable) -> bool {
	symbols.resolve_callable(name).is_some()
		|| (routines.get_function(name).is_some_and(|function| !function.changes_row_count())
			&& routines.get_procedure(name).is_none()
			&& routines.get_generator_function(name).is_none())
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
	let mut columns = Vec::with_capacity(all_udfs.len());
	let mut values = Vec::with_capacity(all_udfs.len());

	for udf in &all_udfs {
		check_arity(&udf.callable.parameters, udf.arg_expressions.len(), &udf.name, &udf.fragment)?;
		let mut func_symbols = ctx.symbols.clone();
		func_symbols.enter_scope();

		for (cap_name, cap_var) in &udf.callable.captured {
			func_symbols.set(cap_name.clone(), cap_var.clone(), true)?;
		}

		let mut arg_types = Vec::with_capacity(udf.arg_expressions.len());
		for (param, arg_expr) in udf.callable.parameters.iter().zip(udf.arg_expressions.iter()) {
			let eval_ctx = session.with_eval_empty();
			let arg_col = ResolvedExpr::new(arg_expr.clone(), "udf_arg").evaluate(&eval_ctx)?;
			arg_types.push(from_field(&arg_col.0)?.value_type.unwrap_or(ValueType::Any));
			let cast = cast_to_parameter_type(&eval_ctx, param, arg_col)?;
			let value = ColumnView::try_from(&cast)?.get_value(0);
			let param_name = strip_dollar_prefix(param.name.text()).to_string();
			func_symbols.set(param_name, Variable::scalar(value), true)?;
		}

		let mut vm = Vm::from_services(func_symbols, &ctx.services, &EMPTY_PARAMS, ctx.identity);
		let mut func_result: Vec<Frame> = Vec::new();
		vm.run(&ctx.services, rx, &udf.callable.body, &mut func_result)?;
		let result_var = collect_call_result(&mut vm, &mut func_result);
		let value = match result_var {
			Variable::Columns {
				batch: c,
			} if is_scalar(&c) => scalar_value(&c)?,
			_ => Value::none(),
		};

		let return_type = match &udf.callable.return_type {
			Some(declared) => declared.clone(),
			None => TypeConstraint::unconstrained(typed_once(&udf.name, &udf.fragment, || {
				infer_return_type(
					&udf.callable,
					&arg_types,
					&session.with_eval_empty(),
					&mut QueryTyper::new(ctx, rx, &udf.name, &udf.fragment),
				)
			})?),
		};
		let data = declared_return_column(
			&session.with_eval_empty(),
			vec![value],
			&return_type,
			&udf.name,
			&udf.fragment,
		)?;
		values.push(ColumnView::try_from(&data)?.get_value(0));
		columns.push((udf.result_column.text().to_string(), FieldType::from(return_type.get_type())));
	}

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
