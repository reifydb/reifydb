// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	expression::{AliasExpression, Expression, name::display_label, reference::IdentExpression},
	value::{
		batch::{
			batch,
			scalar::{is_scalar, scalar_value},
		},
		column::{
			builder::ColumnBuilder,
			factory::{none, rename},
			headers::ColumnHeaders,
		},
	},
};
use reifydb_evaluate::{
	expression::{
		context::EvalContext,
		udf_extract::{ExtractedUdf, extract_udf_calls},
	},
	stack::{SymbolTable, Variable, strip_dollar_prefix},
	tree::ResolvedExpr,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql::instruction::Instruction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::ColumnView,
		frame::frame::Frame,
		system_columns::{is_system_field, user_columns},
	},
};
use tracing::instrument;

use crate::vm::{
	exec::call::{
		collect_call_result,
		return_column::{
			cast_to_declared_return_type, cast_to_parameter_type, check_arity, declared_return_column,
			untyped_return_column,
		},
	},
	vm::{EMPTY_PARAMS, UdfCall, Vm},
	volcano::{
		query::{QueryContext, QueryNode, eval_context_from_query},
		user_pairs, with_user_columns,
	},
};

struct LoweredUdfCall {
	udf: ExtractedUdf,

	lowered_args: Vec<ResolvedExpr>,
}

pub(crate) struct UdfEvalNode {
	input: Box<dyn QueryNode>,
	udf_calls: Vec<ExtractedUdf>,
	context: Option<(Arc<QueryContext>, Vec<LoweredUdfCall>)>,
}

impl UdfEvalNode {
	pub fn new(input: Box<dyn QueryNode>, udf_calls: Vec<ExtractedUdf>) -> Self {
		Self {
			input,
			udf_calls,
			context: None,
		}
	}

	pub fn wrap_if_needed(
		input: Box<dyn QueryNode>,
		expressions: &[Expression],
		symbols: &SymbolTable,
	) -> (Box<dyn QueryNode>, Vec<Expression>, Vec<String>) {
		let mut counter = 0;
		let mut all_udfs = Vec::new();
		let rewritten: Vec<Expression> = expressions
			.iter()
			.map(|e| {
				let (expr, udfs) = extract_udf_calls(e, symbols, &mut counter);
				let expr = named_after(e, expr, &udfs);
				all_udfs.extend(udfs);
				expr
			})
			.collect();

		if all_udfs.is_empty() {
			(input, expressions.to_vec(), Vec::new())
		} else {
			let udf_names: Vec<String> =
				all_udfs.iter().map(|u| u.result_column.text().to_string()).collect();
			(Box::new(UdfEvalNode::new(input, all_udfs)), rewritten, udf_names)
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::args")]
	fn eval_args(call: &LoweredUdfCall, eval_ctx: &EvalContext) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let arguments = ResolvedExpr::evaluate_each(eval_ctx, &call.lowered_args.iter().collect::<Vec<_>>())?;
		let mut arg_columns = Vec::with_capacity(arguments.len());
		for (argument, parameter) in arguments.into_iter().zip(call.udf.callable.parameters.iter()) {
			arg_columns.push(cast_to_parameter_type(eval_ctx, parameter, argument)?);
		}
		Ok(arg_columns)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::vectorized")]
	fn run_vectorized<'a>(
		rx: &mut Transaction<'a>,
		stored_ctx: &QueryContext,
		eval_ctx: &EvalContext,
		call: &LoweredUdfCall,
		arg_columns: &[(FieldRef, ArrayRef)],
		row_count: usize,
	) -> Result<(FieldRef, ArrayRef), ValueError> {
		let mut func_symbols = stored_ctx.symbols.clone();
		func_symbols.enter_scope();

		for (cap_name, cap_var) in &call.udf.callable.captured {
			func_symbols.set(cap_name.clone(), cap_var.clone(), true)?;
		}

		for (param, arg_col) in call.udf.callable.parameters.iter().zip(arg_columns.iter()) {
			let param_name = strip_dollar_prefix(param.name.text()).to_string();
			let col_var = Variable::columns(batch(vec![arg_col.clone()])?);
			func_symbols.set(param_name, col_var, true)?;
		}

		let mut vm = Vm::with_batch_size_from_services(
			func_symbols,
			row_count,
			UdfCall {
				fragment: call.udf.fragment.clone(),
				return_type: call.udf.callable.return_type.clone(),
			},
			&stored_ctx.services,
			&EMPTY_PARAMS,
			stored_ctx.identity,
		);
		let mut func_result: Vec<Frame> = Vec::new();
		vm.run(&stored_ctx.services, rx, &call.udf.callable.body, &mut func_result)?;

		let result_var = collect_call_result(&mut vm, &mut func_result);
		let first = match &result_var {
			Variable::Columns {
				batch: c,
				..
			} => user_columns(c).next().map(|(field, array)| (field.clone(), array.clone())),
			_ => None,
		};
		let column = first.unwrap_or_else(|| none(call.udf.result_column.text(), row_count));
		match &call.udf.callable.return_type {
			Some(declared) => cast_to_declared_return_type(
				eval_ctx,
				&ColumnView::try_from(&column)?,
				declared,
				&call.udf.name,
				&call.udf.fragment,
			),
			None => Ok(column),
		}
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::scalar")]
	fn run_scalar<'a>(
		rx: &mut Transaction<'a>,
		stored_ctx: &QueryContext,
		eval_ctx: &EvalContext,
		call: &LoweredUdfCall,
		arg_columns: &[(FieldRef, ArrayRef)],
		row_count: usize,
	) -> Result<(FieldRef, ArrayRef), ValueError> {
		let mut results: Vec<Value> = Vec::with_capacity(row_count);
		let arg_views = arg_columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
		let mut func_symbols = stored_ctx.symbols.clone();

		for row_idx in 0..row_count {
			func_symbols.enter_scope();

			for (cap_name, cap_var) in &call.udf.callable.captured {
				func_symbols.set(cap_name.clone(), cap_var.clone(), true)?;
			}

			for (param, arg_col) in call.udf.callable.parameters.iter().zip(arg_views.iter()) {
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
			vm.run(&stored_ctx.services, rx, &call.udf.callable.body, &mut func_result)?;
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

		match &call.udf.callable.return_type {
			Some(declared) => {
				declared_return_column(eval_ctx, results, declared, &call.udf.name, &call.udf.fragment)
			}
			None => untyped_return_column(results, &call.udf.name, &call.udf.fragment),
		}
	}
}

impl QueryNode for UdfEvalNode {
	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::initialize")]
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError> {
		for udf in &self.udf_calls {
			check_arity(&udf.callable.parameters, udf.arg_expressions.len(), &udf.name, &udf.fragment)?;
		}

		let lowered: Vec<LoweredUdfCall> = self
			.udf_calls
			.drain(..)
			.map(|udf| {
				let lowered_args = udf
					.arg_expressions
					.iter()
					.map(|e| ResolvedExpr::new(e.clone(), "udf_arg"))
					.collect();
				Ok(LoweredUdfCall {
					udf,
					lowered_args,
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()?;

		self.context = Some((Arc::new(ctx.clone()), lowered));
		self.input.initialize(rx, ctx)?;
		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::next")]
	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		let Some(mut columns) = self.input.next(rx, ctx)? else {
			return Ok(None);
		};

		let (stored_ctx, compiled_calls) = self.context.as_ref().unwrap();
		let row_count = columns.num_rows();

		for call in compiled_calls {
			let session = eval_context_from_query(stored_ctx);
			let eval_ctx = session.with_eval(columns.clone(), row_count);

			let arg_columns = Self::eval_args(call, &eval_ctx)?;

			let result_column = if is_vectorizable(
				&call.udf.callable.body,
				&stored_ctx.services.routines,
				&stored_ctx.symbols,
			) {
				Self::run_vectorized(rx, stored_ctx, &eval_ctx, call, &arg_columns, row_count)?
			} else {
				Self::run_scalar(rx, stored_ctx, &eval_ctx, call, &arg_columns, row_count)?
			};

			let mut user = user_pairs(&columns);
			user.push(rename(result_column, call.udf.result_column.text()));
			columns = with_user_columns(user, &columns)?;
		}

		Ok(Some(columns))
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		self.input.headers()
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

pub(crate) fn strip_udf_columns(columns: RecordBatch, udf_names: &[String]) -> Result<RecordBatch, ValueError> {
	if udf_names.is_empty() {
		return Ok(columns);
	}
	let kept = columns
		.schema_ref()
		.fields()
		.iter()
		.zip(columns.columns())
		.filter(|(field, _)| is_system_field(field) || !udf_names.iter().any(|u| u == field.name()))
		.map(|(field, array)| (field.clone(), array.clone()))
		.collect();
	batch(kept)
}

pub(crate) fn evaluate_udfs_no_input(
	expressions: &[Expression],
	ctx: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<Option<(Vec<Expression>, RecordBatch)>, ValueError> {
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
	let mut result_columns = Vec::new();

	for udf in &all_udfs {
		check_arity(&udf.callable.parameters, udf.arg_expressions.len(), &udf.name, &udf.fragment)?;
		let mut func_symbols = ctx.symbols.clone();
		func_symbols.enter_scope();

		for (cap_name, cap_var) in &udf.callable.captured {
			func_symbols.set(cap_name.clone(), cap_var.clone(), true)?;
		}

		for (param, arg_expr) in udf.callable.parameters.iter().zip(udf.arg_expressions.iter()) {
			let eval_ctx = session.with_eval_empty();
			let arg_col = ResolvedExpr::new(arg_expr.clone(), "udf_arg").evaluate(&eval_ctx)?;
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

		let data = match &udf.callable.return_type {
			Some(declared) => rename(
				declared_return_column(
					&session.with_eval_empty(),
					vec![value],
					declared,
					&udf.name,
					&udf.fragment,
				)?,
				udf.result_column.text(),
			),
			None => {
				let mut data = ColumnBuilder::with_capacity(value.get_type(), 1);
				data.push_value(value);
				data.finish(udf.result_column.text())
			}
		};
		result_columns.push(data);
	}

	Ok(Some((rewritten, batch(result_columns)?)))
}
