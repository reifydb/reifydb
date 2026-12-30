// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{
	execution::{ErrorOrigin, ExecutionResult},
	metrics::execution::ExecutionMetrics,
};
use reifydb_policy::inject_from_policies;
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_rql_plan::compile::CompilationResult;
use reifydb_transaction_api::transaction::{TestTransaction, Transaction};
use reifydb_value::{error::ValueError, params::Params, value::duration::Duration};
use tracing::instrument;

#[cfg(not(reifydb_single_threaded))]
use super::forwarded_result;
use crate::{
	policy::PolicyEvaluator,
	vm::{
		Test,
		executor::{
			Executor,
			units::{UnitCursor, error_result, unexecuted_result},
		},
	},
};

impl Executor {
	#[instrument(name = "executor::test", level = "debug", skip(self, txn, cmd), fields(rql = %cmd.rql))]
	pub fn test(&self, txn: &mut TestTransaction<'_>, cmd: Test<'_>) -> ExecutionResult {
		let prepared = self.prepare_test(txn, &cmd.params);
		match prepared {
			Ok(symbols) => self.compile_and_execute_test(txn, cmd, symbols),
			Err(error) => unexecuted_result(error, ErrorOrigin::Statement),
		}
	}

	fn prepare_test(&self, test: &mut TestTransaction<'_>, params: &Params) -> Result<SymbolTable, ValueError> {
		let mut transaction = test_transaction(test);
		let symbols = self.setup_symbols(params, &mut transaction)?;
		self.enforce_test_policy(&symbols, test)?;
		Ok(symbols)
	}

	fn compile_and_execute_test(
		&self,
		test: &mut TestTransaction<'_>,
		cmd: Test<'_>,
		symbols: SymbolTable,
	) -> ExecutionResult {
		let start_compile = self.0.runtime_context.clock.instant();
		let mut transaction = test_transaction(test);
		let compiled = self.compiler.compile(&mut transaction, cmd.rql, &inject_from_policies);
		let params = Arc::new(cmd.params);
		let cursor = match compiled {
			Err(error) => return self.handle_test_compile_error(test, error, cmd.rql, &params),
			Ok(CompilationResult::Ready(compiled)) => {
				let compile_duration = Duration::from_std(start_compile.elapsed());
				UnitCursor::ready(compiled, compile_duration, params, symbols)
			}
			Ok(CompilationResult::Incremental(state)) => UnitCursor::incremental(state, params, symbols),
		};
		cursor.run_to_end(&self.0, &mut test_transaction(test))
	}

	#[inline]
	fn enforce_test_policy(&self, symbols: &SymbolTable, txn: &mut TestTransaction<'_>) -> Result<(), ValueError> {
		let session_type = txn.session_type;
		let session_deny = txn.session_deny;
		PolicyEvaluator::new(&self.0, symbols).enforce_session_policy(
			&mut Transaction::Test(Box::new(txn.reborrow())),
			session_type,
			session_deny,
		)
	}

	#[inline]
	#[cfg_attr(reifydb_single_threaded, allow(unused_variables))]
	fn handle_test_compile_error(
		&self,
		txn: &mut TestTransaction<'_>,
		err: ValueError,
		rql: &str,
		params: &Params,
	) -> ExecutionResult {
		#[cfg(not(reifydb_single_threaded))]
		if let Ok(Some(result_sets)) = self.try_forward_remote_query(
			&mut Transaction::Test(Box::new(txn.reborrow())),
			&err,
			rql,
			params.clone(),
		) {
			return forwarded_result(result_sets);
		}
		error_result(err, ErrorOrigin::Statement, ExecutionMetrics::default())
	}
}

fn test_transaction<'a>(test: &'a mut TestTransaction<'_>) -> Transaction<'a> {
	Transaction::Test(Box::new(test.reborrow()))
}
