// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	interface::catalog::{
		policy::{CallableOp, PolicyTargetType},
		procedure::{Procedure, ProcedureParam, RunAs},
	},
	internal_error,
	value::column::factory,
};
use reifydb_evaluate::stack::{Callable, Variable, strip_dollar_prefix};
use reifydb_policy::inject_from_policies;
use reifydb_routine_abi::{context::ProcedureContext as RoutineProcedureContext, value_call::procedure_batch};
use reifydb_rql::compiler::{CompilationResult, Compiled};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{FunctionErrorKind, ProcedureErrorKind, TypeError, ValueError},
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		column_view::ColumnView,
		identity::IdentityId,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	policy::PolicyEvaluator,
	vm::{
		exec::call::{
			CallContext, batch_variable, collect_call_result,
			return_column::{
				assign_row_numbers_if_absent, cast_to_parameter_type, cast_value_to_parameter_type,
				check_arity, unknown_procedure_error,
			},
		},
		services::Services,
		vm::Vm,
	},
};

impl<'a> Vm<'a> {
	pub(crate) fn call_callable(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		callable: &Callable,
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<(), ValueError> {
		check_arity(&callable.parameters, args.len(), name.text(), name)?;
		let statement = tx.context().statement;
		let ctx = self.eval_ctx(&statement);
		let mut arguments = Vec::with_capacity(args.len());
		for (param, arg) in callable.parameters.iter().zip(args) {
			if param.type_constraint.is_some() {
				arguments.push(cast_value_to_parameter_type(&ctx, param, arg, &FieldType::default())?);
				continue;
			}
			let argument = factory::from_one(strip_dollar_prefix(param.name.text()), arg);
			let cast = cast_to_parameter_type(&ctx, param, argument)?;
			arguments.push(ColumnView::try_from(&cast)?.get_value(0));
		}

		let saved_ip = self.ip;
		self.symbols.enter_scope();

		for (name, var) in &callable.captured {
			self.symbols.set(name.clone(), var.clone(), true)?;
		}

		for (param, arg) in callable.parameters.iter().zip(arguments) {
			let param_name = strip_dollar_prefix(param.name.text()).to_string();
			let declared = param.type_constraint.as_ref().map(|constraint| constraint.get_type());
			self.symbols.set(param_name, parameter_variable(arg, declared), true)?;
		}

		self.ip = 0;
		let mut result = Vec::new();
		let outer_emit = self.emitted_scalar.take();
		self.run_isolated_body(services, tx, &callable.body, &mut result)?;

		let stack_value = collect_call_result(self, &mut result)?;
		self.emitted_scalar = outer_emit;
		self.ip = saved_ip;
		let _ = self.symbols.exit_scope();
		let coerced = self.coerce_return_value(stack_value, callable.return_type.as_ref(), name, &statement)?;
		self.stack.push(coerced);
		Ok(())
	}

	pub(crate) fn call_local_procedure(
		&mut self,
		ctx: CallContext<'_, '_>,
		proc_def: &Procedure,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
	) -> Result<(), ValueError> {
		let (pol_ns, pol_name) = if let Some((ns, n)) = Catalog::split_qualified_name(func_name) {
			(ns, n.to_string())
		} else {
			("default".to_string(), func_name.to_string())
		};
		let session = ctx.tx.context().identity.session;
		PolicyEvaluator::new(ctx.services, &self.symbols).enforce_identity_policy(
			ctx.tx,
			session,
			&pol_ns,
			&pol_name,
			CallableOp::Call,
			PolicyTargetType::Procedure,
		)?;

		match proc_def {
			Procedure::InProcess {
				handler_name,
				..
			}
			| Procedure::ExternC {
				handler_name,
				..
			}
			| Procedure::ExternWasm {
				handler_name,
				..
			} => {
				let handler_name = handler_name.clone();
				if let Some(routine) = ctx.services.routines.get_procedure(&handler_name) {
					let call_params = Params::Ordinal(Arc::new(args));
					let identity = self.identity;
					let mut proc_ctx = RoutineProcedureContext {
						fragment: name.clone(),
						identity,
						row_count: 1,
						runtime_context: &ctx.services.runtime_context,
						tx: ctx.tx,
						params: &call_params,
						catalog: &ctx.services.catalog,
						routines: &ctx.services.routines,
						ioc: &ctx.services.ioc,
					};
					let attach_metadata = routine.attaches_row_metadata();
					let output = routine
						.execute(&mut proc_ctx, &[])
						.map_err(|e| e.with_context(name.clone(), true))?;
					let columns = procedure_batch(routine.as_ref(), output)?;
					let columns = if attach_metadata {
						assign_row_numbers_if_absent(columns)?
					} else {
						columns
					};
					self.stack.push(batch_variable(&columns)?);
					Ok(())
				} else {
					Err(TypeError::Procedure {
						kind: ProcedureErrorKind::NoRegisteredImplementation {
							name: handler_name.clone(),
						},
						message: format!(
							"procedure handler '{}' has no registered implementation",
							handler_name
						),
						fragment: name.clone(),
					}
					.into())
				}
			}
			Procedure::Rql {
				body,
				params,
				run_as,
				..
			}
			| Procedure::Test {
				body,
				params,
				run_as,
				..
			} => {
				let source = body.clone();
				let params = params.clone();
				self.run_body_as(ctx, *run_as, &source, &params, args, name)
			}
		}
	}

	pub(crate) fn call_test_procedure(
		&mut self,
		ctx: CallContext<'_, '_>,
		proc_def: &Procedure,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
	) -> Result<(), ValueError> {
		if !matches!(ctx.tx, Transaction::Test(..)) {
			return Err(TypeError::Procedure {
				kind: ProcedureErrorKind::UndefinedProcedure {
					name: func_name.to_string(),
				},
				message: format!("test procedure {} can only be called from test context", func_name),
				fragment: name.clone(),
			}
			.into());
		}

		let source = proc_def.body().unwrap_or_default().to_string();
		let params = proc_def.params().to_vec();
		let run_as = proc_def
			.run_as()
			.ok_or_else(|| internal_error!("test procedure {} carries no run_as", func_name))?;
		self.run_body_as(ctx, run_as, &source, &params, args, name)
	}

	fn run_body_as(
		&mut self,
		ctx: CallContext<'_, '_>,
		run_as: RunAs,
		source: &str,
		params: &[ProcedureParam],
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let target = match run_as {
			RunAs::System => IdentityId::system(),
			RunAs::Caller => self.identity,
		};
		let prev = ctx.tx.context().clone();
		ctx.tx.set_context(prev.with_current(target));
		let result = self.compile_and_execute_body(
			CallContext {
				services: ctx.services,
				tx: &mut *ctx.tx,
			},
			source,
			params,
			args,
			name,
		);
		ctx.tx.set_context(prev);
		result
	}

	fn compile_and_execute_body(
		&mut self,
		ctx: CallContext<'_, '_>,
		source: &str,
		params: &[ProcedureParam],
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let compiled = ctx.services.compiler.compile_with_policy(ctx.tx, source, inject_from_policies)?;
		match compiled {
			CompilationResult::Ready(compiled_list) => {
				self.execute_procedure_body(ctx, &compiled_list, params, args, name)
			}
			CompilationResult::Incremental(_) => {
				Err(internal_error!("Procedure body should not require incremental compilation"))
			}
		}
	}

	fn execute_procedure_body(
		&mut self,
		ctx: CallContext<'_, '_>,
		compiled_list: &[Compiled],
		proc_params: &[ProcedureParam],
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let args = if args.is_empty() && !proc_params.is_empty() && matches!(self.params, Params::Named(_)) {
			let named: Vec<Value> = proc_params
				.iter()
				.filter_map(|p| self.params.get_named(strip_dollar_prefix(&p.name)).cloned())
				.collect();
			if named.len() != proc_params.len() {
				return Err(TypeError::Function {
					kind: FunctionErrorKind::ArityMismatch {
						expected: proc_params.len(),
						actual: named.len(),
					},
					message: format!(
						"procedure {} expects {} arguments, got {} named",
						name.text(),
						proc_params.len(),
						named.len()
					),
					fragment: name.clone(),
				}
				.into());
			}
			named
		} else {
			args
		};
		if args.len() != proc_params.len() {
			return Err(TypeError::Function {
				kind: FunctionErrorKind::ArityMismatch {
					expected: proc_params.len(),
					actual: args.len(),
				},
				message: format!(
					"procedure {} expects {} arguments, got {}",
					name.text(),
					proc_params.len(),
					args.len()
				),
				fragment: name.clone(),
			}
			.into());
		}

		let saved_ip = self.ip;
		self.symbols.enter_scope();

		let statement = ctx.tx.context().statement;
		for (param_def, arg) in proc_params.iter().zip(args) {
			let bare_name = strip_dollar_prefix(&param_def.name);
			let arg = self.coerce_value(
				arg,
				&param_def.param_type.get_type(),
				Fragment::internal(bare_name),
				&statement,
			)?;
			self.symbols.set(
				param_def.name.clone(),
				parameter_variable(arg, Some(param_def.param_type.get_type())),
				true,
			)?;
		}

		let mut proc_result = Vec::new();
		let outer_emit = self.emitted_scalar.take();
		for compiled in compiled_list.iter() {
			self.ip = 0;
			self.run(ctx.services, ctx.tx, &compiled.instructions, &mut proc_result)?;
			if !self.control_flow.is_normal() {
				break;
			}
		}

		let stack_value = collect_call_result(self, &mut proc_result)?;
		self.emitted_scalar = outer_emit;
		self.ip = saved_ip;
		let _ = self.symbols.exit_scope();
		self.stack.push(stack_value);
		Ok(())
	}

	#[cfg(not(reifydb_single_threaded))]
	pub(crate) fn call_remote_procedure(
		&mut self,
		services: &Arc<Services>,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
		address: &str,
		token: Option<&str>,
	) -> Result<(), ValueError> {
		if let Some(ref registry) = services.remote_registry {
			let param_refs: Vec<String> = (1..=args.len()).map(|i| format!("${}", i)).collect();
			let remote_rql = format!("CALL {}({})", func_name, param_refs.join(", "));
			let frames =
				registry.forward_query(address, &remote_rql, Params::Ordinal(Arc::new(args)), token)?;
			if let Some(frame) = frames.into_iter().next() {
				self.stack.push(batch_variable(&frame.batch)?);
			} else {
				self.stack.push(Variable::scalar(Value::none()));
			}
			Ok(())
		} else {
			Err(TypeError::Procedure {
				kind: ProcedureErrorKind::UndefinedProcedure {
					name: func_name.to_string(),
				},
				message: format!("Unknown procedure: {}", func_name),
				fragment: name.clone(),
			}
			.into())
		}
	}

	pub(crate) fn call_builtin_or_error(
		&mut self,
		ctx: CallContext<'_, '_>,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
		is_procedure_call: bool,
	) -> Result<(), ValueError> {
		if let Some(routine) = ctx.services.routines.get_procedure(func_name) {
			return self.call_procedure_routine(ctx, routine, args, name, func_name);
		}
		if let Some(generator) = ctx.services.routines.get_generator_function(func_name) {
			return self.call_generator_function(ctx, generator, args, name);
		}
		if is_procedure_call {
			return Err(unknown_procedure_error(func_name, name));
		}
		self.call_plain_function(ctx, args, name, func_name)
	}
}

fn parameter_variable(value: Value, declared: Option<ValueType>) -> Variable {
	match (declared, &value) {
		(Some(ValueType::Any) | None, _) => Variable::scalar(value),
		(Some(declared @ ValueType::Option(_)), _) => Variable::typed_scalar(value, FieldType::from(declared)),
		(
			Some(declared),
			Value::None {
				..
			},
		) => Variable::typed_scalar(value, FieldType::from(ValueType::Option(Box::new(declared)))),
		(Some(declared), _) => Variable::typed_scalar(value, FieldType::from(declared)),
	}
}
