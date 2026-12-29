// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{
	interface::catalog::procedure::{Procedure, ProcedureParam, RunAs},
	internal_error,
};
use reifydb_policy::inject_from_policies;
use reifydb_routine_abi::context::ProcedureContext as RoutineProcedureContext;
use reifydb_rql_compiler::compiler::{CompilationResult, Compiled};
use reifydb_rql_evaluate::stack::{Variable, callee::Callee, strip_dollar_prefix};
use reifydb_rql_plan::instruction::Instruction;
use reifydb_runtime::context::{statement::StatementContext, transaction::TransactionContext};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{FunctionErrorKind, ProcedureErrorKind, TypeError, ValueError},
	fragment::Fragment,
	params::Params,
	value::{Value, identity::IdentityId},
};

#[cfg(not(reifydb_single_threaded))]
use crate::call::call_rql;
#[cfg(not(reifydb_single_threaded))]
use crate::vm::exec::call::result_set_variable;
use crate::vm::{
	analyze::analyzer::Analyzer,
	callable::{CallSite, enforce_call_policy, number_rows, procedure_rows},
	exec::call::{CallContext, parameter_variable, return_column::unknown_procedure_error, statement_context},
	services::Services,
	vm::{Vm, frame::CallKind},
};

struct LocalCall<'a> {
	procedure: &'a Procedure,
	args: Vec<Value>,
	name: &'a Fragment,
}

impl Vm {
	pub(crate) fn call_local_procedure(
		&mut self,
		ctx: CallContext<'_, '_>,
		proc_def: &Procedure,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
	) -> Result<(), ValueError> {
		self.enforce_session_call_policy(ctx.services, ctx.tx, func_name)?;
		let call = LocalCall {
			procedure: proc_def,
			args,
			name,
		};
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
			} => self.call_handler(ctx, handler_name, call),
			Procedure::Rql {
				run_as,
				..
			}
			| Procedure::Test {
				run_as,
				..
			} => self.run_body_as(ctx, *run_as, call),
		}
	}

	fn enforce_session_call_policy(
		&self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		func_name: &str,
	) -> Result<(), ValueError> {
		let session = tx.context().identity.session;
		enforce_call_policy(services, &self.symbols, tx, session, func_name, CallSite::Named)
	}

	fn call_handler(
		&mut self,
		context: CallContext<'_, '_>,
		handler_name: &str,
		call: LocalCall<'_>,
	) -> Result<(), ValueError> {
		let Some(routine) = context.services.routines.get_procedure(handler_name) else {
			return Err(TypeError::Procedure {
				kind: ProcedureErrorKind::NoRegisteredImplementation {
					name: handler_name.to_string(),
				},
				message: format!(
					"procedure handler '{}' has no registered implementation",
					handler_name
				),
				fragment: call.name.clone(),
			}
			.into());
		};
		let params = Params::Ordinal(Arc::new(call.args));
		let analyzer = Analyzer::new(&context.services);
		let mut procedure_context = RoutineProcedureContext {
			fragment: call.name.clone(),
			identity: self.identity,
			row_count: 1,
			runtime_context: &context.services.runtime_context,
			tx: context.tx,
			params: &params,
			catalog: &context.services.catalog,
			routines: &context.services.routines,
			ioc: &context.services.ioc,
			analyzer: &analyzer,
		};
		let attach_metadata = routine.attaches_row_metadata();
		let output = routine
			.execute(&mut procedure_context, &[])
			.map_err(|error| error.with_context(call.name.clone(), true))?;
		let (layout, rows) = procedure_rows(routine.as_ref(), output)?;
		let (layout, rows) = if attach_metadata {
			number_rows(layout, rows)?
		} else {
			(layout, rows)
		};
		self.stack.push(Variable::rows(Arc::new(layout), Arc::new(rows)));
		Ok(())
	}

	pub(crate) fn call_test_procedure(
		&mut self,
		ctx: CallContext<'_, '_>,
		proc_def: &Procedure,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
	) -> Result<(), ValueError> {
		check_test_transaction(ctx.tx, func_name, name)?;
		let run_as = declared_run_as(proc_def, func_name)?;
		let call = LocalCall {
			procedure: proc_def,
			args,
			name,
		};
		self.run_body_as(ctx, run_as, call)
	}

	fn run_body_as(
		&mut self,
		context: CallContext<'_, '_>,
		run_as: RunAs,
		call: LocalCall<'_>,
	) -> Result<(), ValueError> {
		let target = self.body_identity(run_as);
		let previous = switch_identity(context.tx, target);
		let LocalCall {
			procedure,
			args,
			name,
		} = call;
		let (units, args) =
			match self.prepare_procedure_body(context.services, context.tx, procedure, args, name) {
				Ok(prepared) => prepared,
				Err(error) => {
					context.tx.set_context(previous);
					return Err(error);
				}
			};
		self.enter_procedure_body(context.tx, procedure, name, units, args, previous)
	}

	fn body_identity(&self, run_as: RunAs) -> IdentityId {
		match run_as {
			RunAs::System => IdentityId::system(),
			RunAs::Caller => self.identity,
		}
	}

	fn prepare_procedure_body(
		&self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		procedure: &Procedure,
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<(Arc<Vec<Compiled>>, Vec<Value>), ValueError> {
		let units = compile_body(services, tx, procedure)?;
		let params = procedure.params();
		let args = self.resolve_arguments(params, args, name)?;
		check_procedure_arity(params, &args, name)?;
		self.check_call_depth()?;
		Ok((units, args))
	}

	fn enter_procedure_body(
		&mut self,
		tx: &Transaction<'_>,
		procedure: &Procedure,
		name: &Fragment,
		units: Arc<Vec<Compiled>>,
		args: Vec<Value>,
		previous: Arc<TransactionContext>,
	) -> Result<(), ValueError> {
		let body = first_unit(&units);
		let kind = CallKind::Procedure {
			units,
			unit: 0,
			previous,
		};
		let callee = Callee::Procedure {
			id: procedure.id(),
			name: name.clone(),
		};
		self.push_call_frame(body, kind, callee, name)?;
		self.declare_request_params()?;
		let statement = statement_context(tx);
		self.declare_params(procedure.params(), args, &statement)
	}

	fn resolve_arguments(
		&self,
		params: &[ProcedureParam],
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<Vec<Value>, ValueError> {
		let (Params::Named(_), [], [_, ..]) = (self.params().as_ref(), args.as_slice(), params) else {
			return Ok(args);
		};
		let named: Vec<Value> = params
			.iter()
			.filter_map(|param| self.params().get_named(strip_dollar_prefix(&param.name)).cloned())
			.collect();
		if named.len() != params.len() {
			return Err(TypeError::Function {
				kind: FunctionErrorKind::ArityMismatch {
					expected: params.len(),
					actual: named.len(),
				},
				message: format!(
					"procedure {} expects {} arguments, got {} named",
					name.text(),
					params.len(),
					named.len()
				),
				fragment: name.clone(),
			}
			.into());
		}
		Ok(named)
	}

	fn declare_params(
		&mut self,
		params: &[ProcedureParam],
		args: Vec<Value>,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let params = params.iter();
		for (param, arg) in params.zip(args) {
			self.declare_param(param, arg, statement)?;
		}
		Ok(())
	}

	fn declare_param(
		&mut self,
		param: &ProcedureParam,
		arg: Value,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let value = self.coerce_argument(param, arg, statement)?;
		let name = param.name.clone();
		let declared = Some(&param.param_type);
		let variable = parameter_variable(value, declared);
		self.symbols.set(name, variable, true)
	}

	fn coerce_argument(
		&self,
		param: &ProcedureParam,
		arg: Value,
		statement: &StatementContext,
	) -> Result<Value, ValueError> {
		let fragment = Fragment::internal(strip_dollar_prefix(&param.name));
		self.coerce_value(arg, &param.param_type.get_type(), fragment, statement)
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
			let remote_rql = call_rql(func_name, args.len())?;
			let result_sets = registry
				.forward_query(address, &remote_rql, Params::Ordinal(Arc::new(args)), token)
				.map_err(|mut err| {
					if matches!(
						err.0.fragment,
						Fragment::Statement { .. } | Fragment::Derived { .. }
					) {
						err.0.with_fragment(name.clone());
					}
					err
				})?;
			if let Some(result_set) = result_sets.into_iter().next() {
				self.stack.push(result_set_variable(result_set));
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
		if is_procedure_call {
			return Err(unknown_procedure_error(func_name, name));
		}
		self.call_plain_function(ctx, args, name, func_name)
	}
}

fn check_test_transaction(tx: &Transaction<'_>, func_name: &str, name: &Fragment) -> Result<(), ValueError> {
	let Transaction::Test(..) = tx else {
		return Err(TypeError::Procedure {
			kind: ProcedureErrorKind::UndefinedProcedure {
				name: func_name.to_string(),
			},
			message: format!("test procedure {} can only be called from test context", func_name),
			fragment: name.clone(),
		}
		.into());
	};
	Ok(())
}

fn declared_run_as(procedure: &Procedure, func_name: &str) -> Result<RunAs, ValueError> {
	procedure.run_as().ok_or_else(|| internal_error!("test procedure {} carries no run_as", func_name))
}

fn switch_identity(tx: &mut Transaction<'_>, target: IdentityId) -> Arc<TransactionContext> {
	let previous = tx.context().clone();
	tx.set_context(previous.with_current(target));
	previous
}

fn compile_body(
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	procedure: &Procedure,
) -> Result<Arc<Vec<Compiled>>, ValueError> {
	let source = procedure.body().unwrap_or_default();
	match services.compiler.compile_exact(tx, source, inject_from_policies)? {
		CompilationResult::Ready(compiled_list) => Ok(compiled_list),
		CompilationResult::Incremental(_) => {
			Err(internal_error!("Procedure body should not require incremental compilation"))
		}
	}
}

pub(crate) fn first_unit(units: &[Compiled]) -> Arc<[Instruction]> {
	match units.first() {
		Some(unit) => Arc::clone(&unit.instructions),
		None => Arc::from([]),
	}
}

fn check_procedure_arity(params: &[ProcedureParam], args: &[Value], name: &Fragment) -> Result<(), ValueError> {
	if args.len() != params.len() {
		return Err(TypeError::Function {
			kind: FunctionErrorKind::ArityMismatch {
				expected: params.len(),
				actual: args.len(),
			},
			message: format!(
				"procedure {} expects {} arguments, got {}",
				name.text(),
				params.len(),
				args.len()
			),
			fragment: name.clone(),
		}
		.into());
	}
	Ok(())
}
