// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{analyze::QueryAnalyzer, error::RoutineError, output::ProcedureOutput};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::params::Params;

pub struct NoAnalyzer;

impl QueryAnalyzer for NoAnalyzer {
	fn analyze(
		&self,
		_tx: &mut Transaction<'_>,
		_rql: &str,
		_params: Params,
	) -> Result<ProcedureOutput, RoutineError> {
		// These suites never analyze; a call here means a procedure reached the analyzer by mistake.
		panic!("no analyzer in the routine test suite")
	}
}
