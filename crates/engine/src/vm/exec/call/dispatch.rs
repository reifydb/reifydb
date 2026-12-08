// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::catalog::procedure::ResolvedProcedure;
use reifydb_transaction::transaction::Transaction;
#[cfg(reifydb_single_threaded)]
use reifydb_value::error::{ProcedureErrorKind, TypeError};
use reifydb_value::{error::ValueError, fragment::Fragment, reifydb_assertions, value::Value};

use crate::vm::{exec::call::CallContext, services::Services, vm::Vm};

impl<'a> Vm<'a> {
	#[inline]
	pub(crate) fn pop_scalar_args(&mut self, arity: usize) -> Result<Vec<Value>, ValueError> {
		let mut args = Vec::with_capacity(arity);
		for _ in 0..arity {
			args.push(match self.pop_value()? {
				Value::Type(ty) => Value::Any(Box::new(Value::Type(ty))),
				other => other,
			});
		}
		args.reverse();
		reifydb_assertions! {
			let popped = args.len();
			assert!(
				popped == arity,
				"argument pop produced {popped} values for an arity-{arity} call; downstream \
				 callees zip params against args by index, so a miscount silently mis-binds \
				 or drops arguments instead of failing the call"
			);
		}
		Ok(args)
	}

	#[inline]
	pub(crate) fn dispatch_resolved_procedure(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
		is_procedure_call: bool,
	) -> Result<(), ValueError> {
		let proc_def = {
			let mut tx_tmp = tx.reborrow();
			services.catalog.find_procedure_by_qualified_name(&mut tx_tmp, func_name)?
		};

		match proc_def {
			Some(ResolvedProcedure::Local(proc_def)) => {
				let ctx = CallContext {
					services,
					tx,
				};
				self.call_local_procedure(ctx, &proc_def, args, name, func_name)
			}
			Some(ResolvedProcedure::Test(proc_def)) => {
				let ctx = CallContext {
					services,
					tx,
				};
				self.call_test_procedure(ctx, &proc_def, args, name, func_name)
			}
			#[cfg(not(reifydb_single_threaded))]
			Some(ResolvedProcedure::Remote {
				address,
				token,
			}) => self.call_remote_procedure(services, args, name, func_name, &address, token.as_deref()),
			#[cfg(reifydb_single_threaded)]
			Some(ResolvedProcedure::Remote {
				..
			}) => Err(TypeError::Procedure {
				kind: ProcedureErrorKind::UndefinedProcedure {
					name: func_name.to_string(),
				},
				message: format!("Unknown procedure: {}", func_name),
				fragment: name.clone(),
			}
			.into()),
			None => {
				let ctx = CallContext {
					services,
					tx,
				};
				self.call_builtin_or_error(ctx, args, name, func_name, is_procedure_call)
			}
		}
	}
}
