// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod admin;
pub(crate) mod durable_subscription;
pub(crate) mod ephemeral_subscribe;
pub(crate) mod symbols;
pub(crate) mod testing;
pub(crate) mod units;

use std::{ops::Deref, sync::Arc};

use reifydb_catalog::{catalog::Catalog, vtable::system::operator_libary::OperatorLibrary};
#[cfg(not(reifydb_single_threaded))]
use reifydb_codec::frame::Frame;
#[cfg(not(reifydb_single_threaded))]
use reifydb_core::metrics::execution::ExecutionMetrics;
use reifydb_core::{execution::ExecutionResult, interface::catalog::policy::SessionOp};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_policy::inject_from_policies;
use reifydb_rql::compiler::{CompilationResult, Compiled, IncrementalCompilation};
use reifydb_runtime::context::clock::Instant;
use reifydb_transaction::transaction::{
	RqlExecutor, Transaction, command::CommandTransaction, deny_default::DenyDefault, query::QueryTransaction,
};
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::error::Diagnostic;
use reifydb_value::{error::ValueError, params::Params, value::duration::Duration};
use tracing::instrument;

use crate::{
	policy::PolicyEvaluator,
	vm::{
		Command, Query,
		exec::ddl::ddl_requires_admin_txn,
		executor::{
			symbols::{populate_identity, populate_symbols},
			units::{
				build_metrics, error_result, execute_compiled_units, select_frames, unexecuted_result,
			},
		},
		services::{EngineConfig, Services},
	},
};
#[cfg(not(reifydb_single_threaded))]
use crate::{remote, vm::executor::units::Emitted};

pub struct Executor(Arc<Services>);

impl Clone for Executor {
	fn clone(&self) -> Self {
		Self(self.0.clone())
	}
}

impl Deref for Executor {
	type Target = Services;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Executor {
	pub fn new(catalog: Catalog, config: EngineConfig, operator_library: OperatorLibrary) -> Self {
		Self(Arc::new(Services::new(catalog, config, operator_library)))
	}

	pub fn services(&self) -> &Arc<Services> {
		&self.0
	}

	pub fn from_services(services: Arc<Services>) -> Self {
		Self(services)
	}

	#[cfg(not(reifydb_single_threaded))]
	fn try_forward_remote_query(
		&self,
		tx: &mut Transaction<'_>,
		err: &ValueError,
		rql: &str,
		params: Params,
	) -> Result<Option<Vec<Frame>>, ValueError> {
		if let Some(ref registry) = self.0.remote_registry
			&& remote::is_remote_query(err)
			&& let Some(namespace) = self.compiler.remote_target(tx, rql)?
			&& let Some(address) = namespace.address()
		{
			return registry.forward_query(address, rql, params, namespace.token()).map(Some);
		}
		Ok(None)
	}
}

impl RqlExecutor for Executor {
	fn rql(&self, tx: &mut Transaction<'_>, rql: &str, params: Params) -> ExecutionResult {
		Executor::rql(self, tx, rql, params)
	}
}

impl Executor {
	#[instrument(name = "executor::setup_symbols", level = "debug", skip_all)]
	fn setup_symbols(&self, params: &Params, tx: &mut Transaction<'_>) -> Result<SymbolTable, ValueError> {
		let mut symbols = SymbolTable::new();
		populate_symbols(&mut symbols, params)?;
		populate_identity(&mut symbols, &self.catalog, tx)?;
		Ok(symbols)
	}

	#[instrument(name = "executor::compile", level = "debug", skip(self, tx), fields(rql = %rql))]
	fn compile_query(&self, tx: &mut Transaction<'_>, rql: &str) -> Result<CompilationResult, ValueError> {
		self.compiler.compile_with_policy(tx, rql, inject_from_policies)
	}

	#[instrument(name = "executor::rql", level = "debug", skip(self, tx, params), fields(rql = %rql))]
	pub fn rql(&self, tx: &mut Transaction<'_>, rql: &str, params: Params) -> ExecutionResult {
		let setup = self.setup_symbols(&params, tx);
		let request = Query {
			rql,
			params,
		};
		match setup {
			Ok(symbols) => self.compile_and_execute(tx, request, symbols),
			Err(error) => unexecuted_result(error),
		}
	}

	fn compile_and_execute(
		&self,
		tx: &mut Transaction<'_>,
		request: Query<'_>,
		symbols: SymbolTable,
	) -> ExecutionResult {
		let start_compile = self.0.runtime_context.clock.instant();
		let compiled = self.compile_query(tx, request.rql);
		let execution = Execution {
			params: request.params,
			symbols,
			start_compile,
		};
		match compiled {
			Ok(CompilationResult::Ready(units)) => self.execute_ready(tx, &units, execution),
			Ok(CompilationResult::Incremental(state)) => self.execute_incremental(tx, state, execution),
			Err(error) => self.handle_rql_compile_error(tx, error, request.rql, execution.params),
		}
	}

	fn execute_ready(&self, tx: &mut Transaction<'_>, units: &[Compiled], execution: Execution) -> ExecutionResult {
		let compile_duration = Duration::from_std(execution.start_compile.elapsed());
		match execute_compiled_units(&self.0, tx, units, &execution.params, execution.symbols, compile_duration)
		{
			Ok((output, last, saw_output, _, metrics)) => {
				select_frames(saw_output, output, last).into_result(build_metrics(metrics))
			}
			Err(failure) => error_result(failure.error, build_metrics(failure.partial_metrics)),
		}
	}

	fn execute_incremental(
		&self,
		tx: &mut Transaction<'_>,
		state: IncrementalCompilation,
		execution: Execution,
	) -> ExecutionResult {
		match tx {
			Transaction::Admin(admin) => {
				self.execute_admin_incremental(admin, state, &execution.params, execution.symbols)
			}
			Transaction::Test(test) => {
				self.execute_test_incremental(test, state, &execution.params, execution.symbols)
			}
			Transaction::Command(_) | Transaction::Query(_) => unexecuted_result(ddl_requires_admin_txn()),
		}
	}

	#[inline]
	#[cfg_attr(reifydb_single_threaded, allow(unused_variables))]
	fn handle_rql_compile_error(
		&self,
		tx: &mut Transaction<'_>,
		err: ValueError,
		rql: &str,
		params: Params,
	) -> ExecutionResult {
		#[cfg(not(reifydb_single_threaded))]
		if let Ok(Some(frames)) = self.try_forward_remote_query(tx, &err, rql, params) {
			return forwarded_result(frames);
		}
		unexecuted_result(err)
	}

	#[instrument(name = "executor::command", level = "debug", skip(self, txn, cmd), fields(rql = %cmd.rql))]
	pub fn command(&self, txn: &mut CommandTransaction, cmd: Command<'_>) -> ExecutionResult {
		let mut transaction = Transaction::Command(txn);
		let prepared = self.prepare(&mut transaction, &cmd.params, SessionOp::Command);
		match prepared {
			Ok(symbols) => self.compile_and_execute_command(&mut transaction, cmd, symbols),
			Err(error) => unexecuted_result(error),
		}
	}

	fn prepare(
		&self,
		tx: &mut Transaction<'_>,
		params: &Params,
		operation: SessionOp,
	) -> Result<SymbolTable, ValueError> {
		let symbols = self.setup_symbols(params, tx)?;
		let evaluator = PolicyEvaluator::new(&self.0, &symbols);
		let deny = DenyDefault::new(false);
		evaluator.enforce_session_policy(tx, operation, deny)?;
		Ok(symbols)
	}

	fn compile_and_execute_command(
		&self,
		tx: &mut Transaction<'_>,
		cmd: Command<'_>,
		symbols: SymbolTable,
	) -> ExecutionResult {
		let start_compile = self.0.runtime_context.clock.instant();
		let compiled = self.compile_query(tx, cmd.rql);
		let execution = Execution {
			params: cmd.params,
			symbols,
			start_compile,
		};
		match compiled {
			Ok(CompilationResult::Ready(units)) => self.execute_ready(tx, &units, execution),
			Ok(CompilationResult::Incremental(state)) => self.execute_incremental(tx, state, execution),
			Err(error) => self.handle_command_compile_error(error),
		}
	}

	fn handle_command_compile_error(&self, err: ValueError) -> ExecutionResult {
		#[cfg(not(reifydb_single_threaded))]
		if self.0.remote_registry.is_some() && remote::is_remote_query(&err) {
			return unexecuted_result(ValueError(Box::new(Diagnostic {
				code: "REMOTE_002".to_string(),
				message: "Write operations on remote namespaces are not supported".to_string(),
				help: Some("Use the remote instance directly for write operations".to_string()),
				..Default::default()
			})));
		}
		unexecuted_result(err)
	}

	#[instrument(name = "executor::query", level = "debug", skip(self, txn, qry), fields(rql = %qry.rql))]
	pub fn query(&self, txn: &mut QueryTransaction, qry: Query<'_>) -> ExecutionResult {
		let mut transaction = Transaction::Query(txn);
		let prepared = self.prepare(&mut transaction, &qry.params, SessionOp::Query);
		match prepared {
			Ok(symbols) => self.compile_and_execute(&mut transaction, qry, symbols),
			Err(error) => unexecuted_result(error),
		}
	}
}

struct Execution {
	params: Params,
	symbols: SymbolTable,
	start_compile: Instant,
}

#[cfg(not(reifydb_single_threaded))]
fn forwarded_result(frames: Vec<Frame>) -> ExecutionResult {
	Emitted::forwarded(frames).into_result(ExecutionMetrics::default())
}

#[cfg(test)]
mod tests;
