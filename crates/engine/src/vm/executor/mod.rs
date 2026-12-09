// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod admin;
pub(crate) mod ephemeral_subscribe;
pub(crate) mod symbols;
pub(crate) mod testing;
pub(crate) mod units;

use std::{ops::Deref, sync::Arc};

use reifydb_catalog::{
	catalog::Catalog, metrics::storage::metrics::MetricsReader, vtable::system::operator_libary::OperatorLibrary,
};
use reifydb_core::{
	execution::ExecutionResult, interface::catalog::policy::SessionOp, metrics::execution::ExecutionMetrics,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_policy::inject_from_policies;
use reifydb_rql::compiler::CompilationResult;
use reifydb_store_single::SingleStore;
use reifydb_transaction::transaction::{
	RqlExecutor, Transaction, command::CommandTransaction, deny_default::DenyDefault, query::QueryTransaction,
};
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::error::Diagnostic;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::value::frame::frame::Frame;
use reifydb_value::{error::ValueError, params::Params, value::duration::Duration};
use tracing::instrument;

use crate::{
	policy::PolicyEvaluator,
	vm::{
		Command, Query,
		exec::ddl::ddl_requires_admin_txn,
		executor::{
			symbols::{populate_identity, populate_symbols},
			units::{build_metrics, error_result, execute_compiled_units, select_frames},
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
	pub fn new(
		catalog: Catalog,
		config: EngineConfig,
		operator_library: OperatorLibrary,
		metrics_reader: MetricsReader<SingleStore>,
	) -> Self {
		Self(Arc::new(Services::new(catalog, config, operator_library, metrics_reader)))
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
		let symbols = match self.setup_symbols(&params, tx) {
			Ok(s) => s,
			Err(e) => return error_result(e, ExecutionMetrics::default()),
		};

		let start_compile = self.0.runtime_context.clock.instant();
		let compiled_list = match self.compile_query(tx, rql) {
			Ok(CompilationResult::Ready(compiled)) => compiled,
			Ok(CompilationResult::Incremental(state)) => {
				return match tx {
					Transaction::Admin(txn) => {
						self.execute_admin_incremental(txn, state, &params, symbols)
					}
					Transaction::Test(txn) => {
						self.execute_test_incremental(txn, state, &params, symbols)
					}
					Transaction::Command(_) | Transaction::Query(_) => {
						error_result(ddl_requires_admin_txn(), ExecutionMetrics::default())
					}
				};
			}
			Err(err) => return self.handle_rql_compile_error(tx, err, rql, params),
		};
		let compile_duration = Duration::from_std(start_compile.elapsed());

		match execute_compiled_units(&self.0, tx, &compiled_list, &params, symbols, compile_duration) {
			Ok((output, last, saw_output, _, metrics)) => {
				select_frames(saw_output, output, last).into_result(build_metrics(metrics))
			}
			Err(f) => error_result(f.error, build_metrics(f.partial_metrics)),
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
			return Emitted::forwarded(frames).into_result(ExecutionMetrics::default());
		}
		error_result(err, ExecutionMetrics::default())
	}

	#[instrument(name = "executor::command", level = "debug", skip(self, txn, cmd), fields(rql = %cmd.rql))]
	pub fn command(&self, txn: &mut CommandTransaction, cmd: Command<'_>) -> ExecutionResult {
		let symbols = match self.setup_symbols(&cmd.params, &mut Transaction::Command(&mut *txn)) {
			Ok(s) => s,
			Err(e) => {
				return ExecutionResult {
					frames: vec![],
					named_system_columns: vec![],
					error: Some(e),
					metrics: ExecutionMetrics::default(),
				};
			}
		};

		if let Err(e) = PolicyEvaluator::new(&self.0, &symbols).enforce_session_policy(
			&mut Transaction::Command(&mut *txn),
			SessionOp::Command,
			DenyDefault::new(false),
		) {
			return ExecutionResult {
				frames: vec![],
				named_system_columns: vec![],
				error: Some(e),
				metrics: ExecutionMetrics::default(),
			};
		}

		let start_compile = self.0.runtime_context.clock.instant();
		let compiled = match self.compile_query(&mut Transaction::Command(txn), cmd.rql) {
			Ok(CompilationResult::Ready(compiled)) => compiled,
			Ok(CompilationResult::Incremental(_)) => {
				return error_result(ddl_requires_admin_txn(), ExecutionMetrics::default());
			}
			Err(err) => {
				#[cfg(not(reifydb_single_threaded))]
				if self.0.remote_registry.is_some() && remote::is_remote_query(&err) {
					return ExecutionResult {
						frames: vec![],
						named_system_columns: vec![],
						error: Some(ValueError(Box::new(Diagnostic {
							code: "REMOTE_002".to_string(),
							message: "Write operations on remote namespaces are not supported"
								.to_string(),
							help: Some("Use the remote instance directly for write operations"
								.to_string()),
							..Default::default()
						}))),
						metrics: ExecutionMetrics::default(),
					};
				}
				return ExecutionResult {
					frames: vec![],
					named_system_columns: vec![],
					error: Some(err),
					metrics: ExecutionMetrics::default(),
				};
			}
		};
		let compile_duration = Duration::from_std(start_compile.elapsed());

		match execute_compiled_units(
			&self.0,
			&mut Transaction::Command(txn),
			&compiled,
			&cmd.params,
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

	#[instrument(name = "executor::query", level = "debug", skip(self, txn, qry), fields(rql = %qry.rql))]
	pub fn query(&self, txn: &mut QueryTransaction, qry: Query<'_>) -> ExecutionResult {
		let symbols = match self.setup_symbols(&qry.params, &mut Transaction::Query(&mut *txn)) {
			Ok(s) => s,
			Err(e) => {
				return ExecutionResult {
					frames: vec![],
					named_system_columns: vec![],
					error: Some(e),
					metrics: ExecutionMetrics::default(),
				};
			}
		};

		if let Err(e) = PolicyEvaluator::new(&self.0, &symbols).enforce_session_policy(
			&mut Transaction::Query(&mut *txn),
			SessionOp::Query,
			DenyDefault::new(false),
		) {
			return ExecutionResult {
				frames: vec![],
				named_system_columns: vec![],
				error: Some(e),
				metrics: ExecutionMetrics::default(),
			};
		}

		let start_compile = self.0.runtime_context.clock.instant();
		let compiled = match self.compile_query(&mut Transaction::Query(txn), qry.rql) {
			Ok(CompilationResult::Ready(compiled)) => compiled,
			Ok(CompilationResult::Incremental(_)) => {
				return error_result(ddl_requires_admin_txn(), ExecutionMetrics::default());
			}
			Err(err) => {
				#[cfg(not(reifydb_single_threaded))]
				if let Ok(Some(frames)) = self.try_forward_remote_query(
					&mut Transaction::Query(txn),
					&err,
					qry.rql,
					qry.params,
				) {
					return Emitted::forwarded(frames).into_result(ExecutionMetrics::default());
				}
				return ExecutionResult {
					frames: vec![],
					named_system_columns: vec![],
					error: Some(err),
					metrics: ExecutionMetrics::default(),
				};
			}
		};
		let compile_duration = Duration::from_std(start_compile.elapsed());

		let exec_result = execute_compiled_units(
			&self.0,
			&mut Transaction::Query(txn),
			&compiled,
			&qry.params,
			symbols,
			compile_duration,
		);

		match exec_result {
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
}

#[cfg(test)]
mod tests;
