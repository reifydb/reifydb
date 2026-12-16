// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	execution::ExecutionResult,
	interface::catalog::policy::SessionOp,
	metrics::execution::{ExecutionMetrics, StatementMetrics},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_policy::inject_from_policies;
use reifydb_rql::compiler::{CompilationResult, Compiled, IncrementalCompilation, constrain_policy};
use reifydb_runtime::context::{clock::Instant, statement::StatementContext};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction, deny_default::DenyDefault};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{duration::Duration, system_columns::SystemColumn},
};
use tracing::instrument;

use crate::{
	policy::PolicyEvaluator,
	vm::{
		Admin,
		executor::{
			Executor,
			units::{
				Emitted, build_metrics, error_result, execute_compiled_units, extract_rows_affected,
				select_frames, unexecuted_result,
			},
		},
		vm::{Vm, suspend::Outcome},
	},
};

impl Executor {
	#[instrument(name = "executor::admin", level = "debug", skip(self, txn, cmd), fields(rql = %cmd.rql))]
	pub fn admin(&self, txn: &mut AdminTransaction, cmd: Admin<'_>) -> ExecutionResult {
		let prepared = self.prepare_admin(txn, &cmd.params);
		match prepared {
			Ok(symbols) => self.compile_and_execute_admin(txn, cmd, symbols),
			Err(error) => unexecuted_result(error),
		}
	}

	fn prepare_admin(&self, admin: &mut AdminTransaction, params: &Params) -> Result<SymbolTable, ValueError> {
		let mut transaction = Transaction::Admin(&mut *admin);
		let symbols = self.setup_symbols(params, &mut transaction)?;
		self.enforce_admin_policy(&symbols, admin)?;
		Ok(symbols)
	}

	fn compile_and_execute_admin(
		&self,
		admin: &mut AdminTransaction,
		cmd: Admin<'_>,
		symbols: SymbolTable,
	) -> ExecutionResult {
		let start_compile = self.0.runtime_context.clock.instant();
		let mut transaction = Transaction::Admin(&mut *admin);
		let compiled = self.compile_query(&mut transaction, cmd.rql);
		match compiled {
			Err(error) => self.handle_admin_compile_error(admin, error, cmd.rql, cmd.params),
			Ok(CompilationResult::Ready(compiled)) => {
				self.execute_admin_ready(admin, compiled, &cmd.params, symbols, start_compile)
			}
			Ok(CompilationResult::Incremental(state)) => {
				self.execute_admin_incremental(admin, state, &cmd.params, symbols)
			}
		}
	}

	#[inline]
	fn enforce_admin_policy(&self, symbols: &SymbolTable, txn: &mut AdminTransaction) -> Result<(), ValueError> {
		PolicyEvaluator::new(&self.0, symbols).enforce_session_policy(
			&mut Transaction::Admin(txn),
			SessionOp::Admin,
			DenyDefault::new(true),
		)
	}

	#[inline]
	#[cfg_attr(reifydb_single_threaded, allow(unused_variables))]
	fn handle_admin_compile_error(
		&self,
		txn: &mut AdminTransaction,
		err: ValueError,
		rql: &str,
		params: Params,
	) -> ExecutionResult {
		#[cfg(not(reifydb_single_threaded))]
		if let Ok(Some(frames)) = self.try_forward_remote_query(&mut Transaction::Admin(txn), &err, rql, params)
		{
			return Emitted::forwarded(frames).into_result(ExecutionMetrics::default());
		}
		error_result(err, ExecutionMetrics::default())
	}

	#[inline]
	fn execute_admin_ready(
		&self,
		txn: &mut AdminTransaction,
		compiled: Arc<Vec<Compiled>>,
		params: &Params,
		symbols: SymbolTable,
		start_compile: Instant,
	) -> ExecutionResult {
		let compile_duration = Duration::from_std(start_compile.elapsed());
		match execute_compiled_units(
			&self.0,
			&mut Transaction::Admin(txn),
			&compiled,
			params,
			symbols,
			compile_duration,
		) {
			Ok((output, last, saw_output, _, metrics)) => {
				select_frames(saw_output, output, last).into_result(build_metrics(metrics))
			}
			Err(f) => ExecutionResult {
				frames: vec![],
				named_system_columns: vec![],
				error: Some(f.error),
				metrics: build_metrics(f.partial_metrics),
			},
		}
	}

	pub(crate) fn execute_admin_incremental(
		&self,
		txn: &mut AdminTransaction,
		mut state: IncrementalCompilation,
		params: &Params,
		symbols: SymbolTable,
	) -> ExecutionResult {
		let policy = constrain_policy(inject_from_policies);
		let mut result = vec![];
		let mut output_results = Emitted::default();
		let mut last_named: Vec<SystemColumn> = Vec::new();
		let mut saw_output = false;
		let mut symbols = symbols;
		let mut metrics = Vec::new();
		let params = Arc::new(params.clone());
		loop {
			let start_incr = self.0.runtime_context.clock.instant();
			let next = match self.compiler.compile_next_with_policy(
				&mut Transaction::Admin(txn),
				&mut state,
				&policy,
			) {
				Ok(n) => n,
				Err(e) => return error_result(e, build_metrics(metrics)),
			};
			let compile_duration = Duration::from_std(start_incr.elapsed());

			let Some(compiled) = next else {
				break;
			};

			result.clear();
			let mut tx = Transaction::Admin(txn);
			let statement = StatementContext {
				time: self.0.runtime_context.clock.now(),
			};
			tx.set_context(tx.context().with_statement(statement));
			let mut vm = Vm::from_services(symbols, &self.0, Arc::clone(&params), tx.identity());
			let start_execute = self.0.runtime_context.clock.instant();
			let run_result =
				vm.run(&self.0, &mut tx, &compiled.instructions, &mut result).map(Outcome::expect_done);
			let execute_duration = Duration::from_std(start_execute.elapsed());
			symbols = vm.symbols;

			let rows_affected = match &run_result {
				Ok(()) => match extract_rows_affected(&result) {
					Ok(n) => n,
					Err(e) => return error_result(e, build_metrics(metrics)),
				},
				Err(_) => 0,
			};
			metrics.push(StatementMetrics {
				fingerprint: compiled.fingerprint,
				normalized_rql: compiled.normalized_rql,
				compile_duration,
				execute_duration,
				rows_affected,
			});

			if let Err(e) = run_result {
				return error_result(e, build_metrics(metrics));
			}

			if compiled.is_output {
				saw_output = true;
				output_results.append(&mut result, &compiled.named_system_columns);
			}
			last_named = compiled.named_system_columns;
		}
		let mut last = Emitted::default();
		last.append(&mut result, &last_named);
		select_frames(saw_output, output_results, last).into_result(build_metrics(metrics))
	}
}
