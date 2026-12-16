// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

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
use reifydb_rql::compiler::CompilationResult;
use reifydb_transaction::transaction::{
	RqlExecutor, Transaction, admin::AdminTransaction, command::CommandTransaction, deny_default::DenyDefault,
	query::QueryTransaction,
};
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::error::Diagnostic;
use reifydb_value::{error::ValueError, params::Params, value::duration::Duration};
use tracing::instrument;

use crate::{
	policy::PolicyEvaluator,
	vm::{
		Admin, Command, Query,
		exec::ddl::ddl_requires_admin_txn,
		executor::{
			symbols::{populate_identity, populate_symbols},
			units::{UnitCursor, unexecuted_result},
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
		self.run_blocking(tx, rql, Arc::new(params), None)
	}

	fn run_blocking(
		&self,
		tx: &mut Transaction<'_>,
		rql: &str,
		params: Arc<Params>,
		operation: Option<SessionOp>,
	) -> ExecutionResult {
		match self.start(tx, rql, params, operation) {
			Started::Units(cursor) => cursor.run_to_end(&self.0, tx),
			Started::Finished(result) => result,
		}
	}

	pub(crate) fn start(
		&self,
		tx: &mut Transaction<'_>,
		rql: &str,
		params: Arc<Params>,
		operation: Option<SessionOp>,
	) -> Started {
		let symbols = match self.prepare(tx, &params, operation) {
			Ok(symbols) => symbols,
			Err(error) => return Started::Finished(unexecuted_result(error)),
		};
		let start_compile = self.0.runtime_context.clock.instant();
		match self.compile_query(tx, rql) {
			Ok(CompilationResult::Ready(units)) => {
				let compile_duration = Duration::from_std(start_compile.elapsed());
				Started::Units(UnitCursor::ready(units, compile_duration, params, symbols))
			}
			Ok(CompilationResult::Incremental(state)) => match tx {
				Transaction::Admin(_) | Transaction::Test(_) => {
					Started::Units(UnitCursor::incremental(state, params, symbols))
				}
				Transaction::Command(_) | Transaction::Query(_) => {
					Started::Finished(unexecuted_result(ddl_requires_admin_txn()))
				}
			},
			Err(error) if operation == Some(SessionOp::Command) => {
				Started::Finished(self.handle_command_compile_error(error))
			}
			Err(error) => Started::Finished(self.handle_rql_compile_error(tx, error, rql, &params)),
		}
	}

	fn prepare(
		&self,
		tx: &mut Transaction<'_>,
		params: &Params,
		operation: Option<SessionOp>,
	) -> Result<SymbolTable, ValueError> {
		let symbols = self.setup_symbols(params, tx)?;
		if let Some(operation) = operation {
			let evaluator = PolicyEvaluator::new(&self.0, &symbols);
			let deny = DenyDefault::new(operation == SessionOp::Admin);
			evaluator.enforce_session_policy(tx, operation, deny)?;
		}
		Ok(symbols)
	}

	#[inline]
	#[cfg_attr(reifydb_single_threaded, allow(unused_variables))]
	fn handle_rql_compile_error(
		&self,
		tx: &mut Transaction<'_>,
		err: ValueError,
		rql: &str,
		params: &Params,
	) -> ExecutionResult {
		#[cfg(not(reifydb_single_threaded))]
		if let Ok(Some(frames)) = self.try_forward_remote_query(tx, &err, rql, params.clone()) {
			return forwarded_result(frames);
		}
		unexecuted_result(err)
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

	#[instrument(name = "executor::command", level = "debug", skip(self, txn, cmd), fields(rql = %cmd.rql))]
	pub fn command(&self, txn: &mut CommandTransaction, cmd: Command<'_>) -> ExecutionResult {
		let mut transaction = Transaction::Command(txn);
		self.run_blocking(&mut transaction, cmd.rql, Arc::new(cmd.params), Some(SessionOp::Command))
	}

	#[instrument(name = "executor::query", level = "debug", skip(self, txn, qry), fields(rql = %qry.rql))]
	pub fn query(&self, txn: &mut QueryTransaction, qry: Query<'_>) -> ExecutionResult {
		let mut transaction = Transaction::Query(txn);
		self.run_blocking(&mut transaction, qry.rql, Arc::new(qry.params), Some(SessionOp::Query))
	}

	#[instrument(name = "executor::admin", level = "debug", skip(self, txn, cmd), fields(rql = %cmd.rql))]
	pub fn admin(&self, txn: &mut AdminTransaction, cmd: Admin<'_>) -> ExecutionResult {
		let mut transaction = Transaction::Admin(txn);
		self.run_blocking(&mut transaction, cmd.rql, Arc::new(cmd.params), Some(SessionOp::Admin))
	}
}

pub(crate) enum Started {
	Units(UnitCursor),
	Finished(ExecutionResult),
}

#[cfg(not(reifydb_single_threaded))]
fn forwarded_result(frames: Vec<Frame>) -> ExecutionResult {
	Emitted::forwarded(frames).into_result(ExecutionMetrics::default())
}

#[cfg(test)]
mod tests;
